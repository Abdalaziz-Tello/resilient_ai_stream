import 'dart:convert';

import 'chaos_plan.dart';
import 'split_mix64.dart';

/// Returns token [index] of [generation]: numbered, and multi-byte throughout
/// (3-byte brackets, 2-byte Arabic, a 4-byte emoji), so arbitrary byte splits
/// land inside UTF-8 characters.
String chaosToken(int generation, int index) =>
    '⟨g$generation·${index.toString().padLeft(3, '0')}·مرحبا 👋🏽⟩';

/// One event of a scripted generation, in Claude Messages API format.
final class ScriptedEvent {
  /// Creates event [index] of a generation.
  const ScriptedEvent(this.index, this.type, this.json, this.token);

  /// Position in the generation from zero; its SSE ID is `index + 1`.
  final int index;

  /// The SSE `event:` name.
  final String type;

  /// The JSON payload of the `data:` line.
  final String json;

  /// The answer text this event carries, or `null` for a non-text event.
  final String? token;

  /// Whether this is the completion event (`message_stop`).
  bool get isCompletion => type == 'message_stop';
}

/// The events of one generation: `message_start`, one text delta per token,
/// `message_delta` with the stop reason, then `message_stop`.
List<ScriptedEvent> scriptedGeneration(int generation, int tokenCount) {
  var index = 0;
  ScriptedEvent event(String type, Map<String, Object?> payload,
          [String? token]) =>
      ScriptedEvent(
          index++, type, jsonEncode({'type': type, ...payload}), token);
  return [
    event('message_start', {
      'message': {
        'id': 'msg_g$generation',
        'usage': {'input_tokens': 12},
      },
    }),
    for (var i = 1; i <= tokenCount; i++)
      event(
        'content_block_delta',
        {
          'index': 0,
          'delta': {'type': 'text_delta', 'text': chaosToken(generation, i)},
        },
        chaosToken(generation, i),
      ),
    event('message_delta', {
      'delta': {'stop_reason': 'end_turn'},
      'usage': {'output_tokens': tokenCount},
    }),
    event('message_stop', const {}),
  ];
}

/// The bytes one connection sends, and where each event ends in them.
final class WireLayout {
  /// Creates a layout; [eventEnds] holds the byte offset just after each of
  /// [events], in wire order.
  const WireLayout(this.bytes, this.events, this.eventEnds, this.corruption,
      this.corruptedOrdinal);

  /// The UTF-8 bytes of the whole response body.
  final List<int> bytes;

  /// The events in the order they are sent.
  final List<ScriptedEvent> events;

  /// Byte offset just after each event, including its blank line.
  final List<int> eventEnds;

  /// The corruption applied to one event, if any.
  final Corruption? corruption;

  /// Which event, by position in [events], is corrupted.
  final int? corruptedOrdinal;

  /// Resolves [cut] to a byte offset in this connection.
  int resolve(CutPoint cut) {
    final count = events.length;
    switch (cut) {
      case AnyByte(:final permille):
        return bytes.length * permille ~/ 1000;
      case InsideFrame(:final framePermille, :final innerPermille):
        final ordinal = count * framePermille ~/ 1000;
        final start = ordinal == 0 ? 0 : eventEnds[ordinal - 1];
        final width = eventEnds[ordinal] - start;
        return start + 1 + (width - 2) * innerPermille ~/ 1000;
      case FrameBoundary(:final framePermille):
        final beforeCompletion = count - 1;
        if (beforeCompletion <= 0) return 0;
        return eventEnds[beforeCompletion * framePermille ~/ 1000];
    }
  }
}

/// A backend that serves [plan]'s generation and honours the resume
/// contract: a request with `Last-Event-ID` replays the same generation from
/// just after that ID (plus a seeded overlap of already-seen events); a
/// request without one starts a new generation.
final class ScriptedServer {
  /// Creates the server for [plan].
  ScriptedServer(this.plan);

  /// The scenario being served.
  final ChaosPlan plan;
  int _freshGenerations = 0;
  int _currentGeneration = 0;

  /// Builds the response body for connection [attempt], counted from zero.
  WireLayout respond(int attempt, String? lastEventId) {
    final List<ScriptedEvent> events;
    if (lastEventId == null || _currentGeneration == 0) {
      _currentGeneration = ++_freshGenerations;
      events = scriptedGeneration(_currentGeneration, plan.tokenCount);
    } else {
      final all = scriptedGeneration(_currentGeneration, plan.tokenCount);
      final resumeFrom =
          int.parse(lastEventId) - plan.replayOverlapFor(attempt);
      events = all.sublist(resumeFrom.clamp(0, all.length));
    }
    final fault = plan.faultFor(attempt);
    return _encode(events, fault is CorruptEvent ? fault : null,
        SplitMix64(deriveSeed(plan.seed, 2000 + attempt)));
  }

  WireLayout _encode(
      List<ScriptedEvent> events, CorruptEvent? fault, SplitMix64 rng) {
    final count = events.length;
    final ordinal = fault == null
        ? null
        : switch (fault.corruption) {
            // Merging needs a following event to merge with.
            Corruption.missingBlankLine =>
              count < 2 ? null : (count - 1) * fault.framePermille ~/ 1000,
            Corruption.strayCarriageReturn ||
            Corruption.misspelledIdField =>
              count * fault.framePermille ~/ 1000,
          };
    final body = StringBuffer();
    final ends = <int>[];
    var byteLength = 0;
    for (var i = 0; i < count; i++) {
      final text = _eventText(events[i], rng, i == ordinal ? fault : null);
      body.write(text);
      byteLength += utf8.encode(text).length;
      ends.add(byteLength);
    }
    return WireLayout(utf8.encode(body.toString()), events, ends,
        ordinal == null ? null : fault!.corruption, ordinal);
  }

  String _eventText(ScriptedEvent event, SplitMix64 rng, CorruptEvent? fault) {
    final idField =
        fault?.corruption == Corruption.misspelledIdField ? 'di' : 'id';
    var dataLine = 'data: ${event.json}';
    if (fault?.corruption == Corruption.strayCarriageReturn) {
      // Strictly inside the line: neither half is empty.
      final at = 1 + (dataLine.length - 2) * fault!.positionPermille ~/ 1000;
      dataLine = '${dataLine.substring(0, at)}\r${dataLine.substring(at)}';
    }
    final blankLine =
        fault?.corruption == Corruption.missingBlankLine ? '' : '\n';
    // Harmless lines a real server or proxy may add; all legal SSE.
    final extra = switch (rng.nextInt(6)) {
      0 => ': keep-alive\n',
      1 => 'x-trace-id: 7f3a\n',
      2 => 'retry: 1500\n',
      _ => '',
    };
    return '$idField: ${event.index + 1}\n'
        'event: ${event.type}\n'
        '$extra$dataLine\n'
        '$blankLine';
  }
}
