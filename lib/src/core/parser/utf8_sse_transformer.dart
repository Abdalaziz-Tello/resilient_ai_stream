import 'dart:async';
import 'dart:convert';
import '../../domain/failures/ai_stream_failure.dart';
import 'raw_sse_event.dart';

/// Decodes UTF-8 across byte boundaries and interprets SSE fields without
/// trimming payload data. Incomplete SSE events at EOF are discarded.
///
/// Invalid UTF-8 inside the stream is a [FormatException] (a protocol
/// failure). A stream that merely *ends* in the middle of a multi-byte
/// character was cut off, so it is reported as a [NetworkStreamFailure].
///
/// **Known deviation from the SSE specification: mixed line endings are
/// rejected.** LF, CRLF and CR line endings are each accepted, but once a
/// stream has used a lone CR, an LF-based ending is reported as a
/// [ProtocolParseStreamFailure], and the reverse. The specification allows
/// mixing them.
///
/// The reason is data integrity. A stray carriage return in an LF stream is,
/// by the specification, a legal line ending, so a conforming parser splits
/// the line: inside or just after the `data` field name, the event becomes
/// unknown fields or empty data and is dropped with no error, while the stream
/// still completes. A stray CR and an intended one are the same byte, so no
/// parser can both conform and keep that event. We know of no AI provider
/// that mixes line endings, so we expect rejecting the mix to cost conforming
/// streams nothing in practice.
///
/// A CR that is the last character of the stream is not judged, because a
/// connection cut between the CR and LF of a CRLF is an interruption. If your
/// own server deliberately mixes line endings, normalise them in a custom
/// transport. See `doc/limitations.md`.
final class Utf8SseTransformer
    extends StreamTransformerBase<List<int>, RawSseEvent> {
  /// NDJSON is an explicit extension, disabled for strict SSE streams.
  final bool allowJsonLines;
  const Utf8SseTransformer({this.allowJsonLines = false});

  @override
  Stream<RawSseEvent> bind(Stream<List<int>> stream) async* {
    final lines = _splitLines(_decodeUtf8(stream));
    String? currentId;
    String currentEvent = '';
    bool explicitId = false;
    bool firstLine = true;
    final dataLines = <String>[];

    await for (var line in lines) {
      if (firstLine) {
        firstLine = false;
        if (line.startsWith('\uFEFF')) line = line.substring(1);
      }
      if (line.isEmpty) {
        if (dataLines.isNotEmpty) {
          yield RawSseEvent(
            id: currentId,
            idIsExplicit: explicitId,
            event: currentEvent.isEmpty ? 'message' : currentEvent,
            data: dataLines.join('\n'),
          );
        }
        dataLines.clear();
        currentEvent = '';
        explicitId = false;
        continue;
      }
      if (line.startsWith(':')) continue;
      if (allowJsonLines && (line.startsWith('{') || line.startsWith('['))) {
        yield RawSseEvent(event: 'json_line', data: line, idIsExplicit: false);
        continue;
      }
      final colon = line.indexOf(':');
      final field = colon < 0 ? line : line.substring(0, colon);
      var value = colon < 0 ? '' : line.substring(colon + 1);
      if (value.startsWith(' ')) value = value.substring(1);
      switch (field) {
        case 'id':
          if (!value.contains('\u0000')) {
            currentId = value;
            explicitId = true;
          }
        case 'event':
          currentEvent = value;
        case 'data':
          dataLines.add(value);
      }
    }
  }
}

/// Chunked UTF-8 decoding that distinguishes malformed bytes (thrown from
/// `add`) from a truncated final character (thrown from `close`).
Stream<String> _decodeUtf8(Stream<List<int>> stream) async* {
  final decoded = _StringCollector();
  final bytes = utf8.decoder.startChunkedConversion(decoded);
  await for (final chunk in stream) {
    bytes.add(chunk);
    yield* decoded.drain();
  }
  try {
    bytes.close();
  } on FormatException catch (e, st) {
    throw NetworkStreamFailure(
      message: 'Stream ended in the middle of a UTF-8 character.',
      cause: e,
      stackTrace: st,
    );
  }
  yield* decoded.drain();
}

final class _StringCollector implements Sink<String> {
  final _pending = <String>[];

  @override
  void add(String data) {
    if (data.isNotEmpty) _pending.add(data);
  }

  @override
  void close() {}

  Stream<String> drain() {
    if (_pending.isEmpty) return const Stream.empty();
    final out = List<String>.of(_pending);
    _pending.clear();
    return Stream.fromIterable(out);
  }
}

const _lineFeed = 0x0A;
const _carriageReturn = 0x0D;

/// Splits decoded text into lines on LF, CRLF or CR, rejecting a stream that
/// mixes lone CR with LF-based endings.
///
/// Lines are yielded as soon as they end, so every complete line before a
/// corruption is still delivered. A CR that is the very last character is not
/// judged: the connection may have been cut between the CR and LF of a CRLF,
/// which is an interruption, not corruption.
Stream<String> _splitLines(Stream<String> chunks) async* {
  final line = StringBuffer();
  var isCrPending = false;
  var usesLineFeed = false;
  var usesLoneCarriageReturn = false;
  await for (final chunk in chunks) {
    for (var i = 0; i < chunk.length; i++) {
      final unit = chunk.codeUnitAt(i);
      if (isCrPending) {
        isCrPending = false;
        if (unit == _lineFeed) {
          usesLineFeed = true; // CRLF; the line was yielded at the CR.
          if (usesLoneCarriageReturn) throw _mixedLineEndings();
          continue;
        }
        usesLoneCarriageReturn = true;
        if (usesLineFeed) throw _mixedLineEndings();
      }
      if (unit == _carriageReturn) {
        isCrPending = true;
      } else if (unit == _lineFeed) {
        usesLineFeed = true;
        if (usesLoneCarriageReturn) throw _mixedLineEndings();
      } else {
        line.writeCharCode(unit);
        continue;
      }
      yield line.toString();
      line.clear();
    }
  }
}

ProtocolParseStreamFailure _mixedLineEndings() =>
    const ProtocolParseStreamFailure(
      message: 'Malformed SSE: a lone carriage return in a stream that uses '
          'line feeds (or the reverse), which would silently split a line.',
    );
