import 'dart:async';

import 'package:resilient_ai_stream/resilient_ai_stream.dart';

import 'chaos_plan.dart';
import 'scripted_server.dart';
import 'split_mix64.dart';

/// What happened on one connection, recorded by [ChaosTransport].
final class ConnectionRecord {
  /// Creates the record for connection [attempt].
  ConnectionRecord(this.attempt, this.fault, this.lastEventId);

  /// Which connection, counted from zero.
  final int attempt;

  /// The fault applied to it.
  final ConnectionFault fault;

  /// The `Last-Event-ID` header the client sent, if any.
  final String? lastEventId;

  /// Whether the client signalled this request's cancellation.
  bool isAbortSignalled = false;

  /// Whether the client listened to the byte stream.
  bool isListened = false;

  /// Whether the client cancelled its subscription to the byte stream.
  bool isCancelled = false;

  /// Whether the server closed the byte stream itself.
  bool isClosedByServer = false;

  /// Bytes actually handed to the client.
  int bytesDelivered = 0;

  /// For each chunk handed to the client: the byte offset just after it, and
  /// the fake time it was delivered. Ground truth for timing metrics.
  final List<({int endOffset, Duration at})> deliveries = [];

  /// Whether a subscription to this connection is still alive.
  bool get isSubscriptionAlive =>
      isListened && !isCancelled && !isClosedByServer;
}

/// A fake [AiStreamTransport] that serves a [ScriptedServer] and applies
/// [plan]'s faults: arbitrary chunk boundaries, gaps, drops, early closes,
/// stalls, refused or slow opens, and corrupted events.
///
/// Every chunk boundary and gap comes from a [SplitMix64] stream derived from
/// the plan's seed, so a seed reproduces the exact same bytes and timing. Run
/// it inside a `FakeTime` zone: its gaps and stalls are timers.
final class ChaosTransport implements AiStreamTransport {
  /// Creates a transport for [plan]; [openTimeout] must match the client's,
  /// so that [OpenPastDeadline] really outlasts it.
  ChaosTransport(this.plan, {required this.openTimeout, required this.now})
      : _server = ScriptedServer(plan);

  /// Reads the fake clock, to timestamp each delivered chunk.
  final Duration Function() now;

  /// The scenario being served.
  final ChaosPlan plan;

  /// The client's opening deadline.
  final Duration openTimeout;

  final ScriptedServer _server;

  /// One record per connection the client opened, in order.
  final List<ConnectionRecord> connections = [];

  /// Whether the client closed this transport.
  bool isClosed = false;

  /// Number of byte-stream subscriptions still alive.
  int get aliveSubscriptionCount =>
      connections.where((c) => c.isSubscriptionAlive).length;

  @override
  Future<Stream<List<int>>> openByteStream(AiStreamRequest request) async {
    final attempt = connections.length;
    final fault = plan.faultFor(attempt);
    final record =
        ConnectionRecord(attempt, fault, request.headers['Last-Event-ID']);
    connections.add(record);
    unawaited(request.cancelled?.then((_) => record.isAbortSignalled = true));

    switch (fault) {
      case RefuseConnection():
        throw const NetworkStreamFailure(message: 'chaos: connection refused');
      case RejectWithStatus(:final statusCode):
        throw HttpStatusStreamFailure(
            statusCode: statusCode, message: 'chaos: HTTP $statusCode');
      case OpenPastDeadline():
        await _waitPastDeadline(request);
        throw const NetworkStreamFailure(message: 'chaos: opened too late');
      case NoFault() ||
            DropConnection() ||
            CloseEarly() ||
            StallPastIdleTimeout() ||
            CorruptEvent():
        final wire = _server.respond(attempt, record.lastEventId);
        return _deliver(record, wire, fault);
    }
  }

  Future<void> _waitPastDeadline(AiStreamRequest request) {
    final done = Completer<void>();
    final timer = Timer(openTimeout + const Duration(seconds: 5), () {
      if (!done.isCompleted) done.complete();
    });
    unawaited(request.cancelled?.then((_) {
      timer.cancel();
      if (!done.isCompleted) done.complete();
    }));
    return done.future;
  }

  Stream<List<int>> _deliver(
      ConnectionRecord record, WireLayout wire, ConnectionFault fault) {
    final cut = switch (fault) {
      DropConnection(:final at) ||
      CloseEarly(:final at) ||
      StallPastIdleTimeout(:final at) =>
        wire.resolve(at),
      NoFault() ||
      CorruptEvent() ||
      RefuseConnection() ||
      RejectWithStatus() ||
      OpenPastDeadline() =>
        wire.bytes.length,
    };
    final chunks = _chunk(wire.bytes.sublist(0, cut), record.attempt);
    late final StreamController<List<int>> controller;
    Timer? pending;
    var next = 0;

    void finish() {
      switch (fault) {
        case DropConnection():
          controller.addError(
              const NetworkStreamFailure(message: 'chaos: connection dropped'));
          record.isClosedByServer = true;
          unawaited(controller.close());
        case StallPastIdleTimeout():
          break; // Silent until the client gives up and cancels.
        case NoFault() ||
              CloseEarly() ||
              CorruptEvent() ||
              RefuseConnection() ||
              RejectWithStatus() ||
              OpenPastDeadline():
          record.isClosedByServer = true;
          unawaited(controller.close());
      }
    }

    void deliverNext() {
      if (record.isCancelled) return;
      if (next == chunks.length) return finish();
      final (bytes, gap) = chunks[next++];
      pending = Timer(gap, () {
        pending = null;
        if (record.isCancelled) return;
        controller.add(bytes);
        record.bytesDelivered += bytes.length;
        record.deliveries.add((endOffset: record.bytesDelivered, at: now()));
        deliverNext();
      });
    }

    controller = StreamController<List<int>>(
      onListen: () {
        record.isListened = true;
        deliverNext();
      },
      onCancel: () {
        record.isCancelled = true;
        pending?.cancel();
      },
    );
    return controller.stream;
  }

  /// Splits [bytes] into chunks of 1–40 bytes, each with the gap before it.
  List<(List<int>, Duration)> _chunk(List<int> bytes, int attempt) {
    final rng = SplitMix64(deriveSeed(plan.seed, 1000 + attempt));
    final chunks = <(List<int>, Duration)>[];
    for (var start = 0; start < bytes.length;) {
      final end = (start + rng.nextIntInRange(1, 40)).clamp(0, bytes.length);
      final gapMs = start == 0 && plan.firstByteLatencyMs > 0
          ? plan.firstByteLatencyMs
          : rng.nextInt(plan.maxGapMilliseconds + 1);
      chunks.add((bytes.sublist(start, end), Duration(milliseconds: gapMs)));
      start = end;
    }
    return chunks;
  }

  @override
  Future<void> close() async => isClosed = true;
}
