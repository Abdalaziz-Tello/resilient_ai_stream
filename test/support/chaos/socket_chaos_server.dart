import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'chaos_plan.dart';
import 'scripted_server.dart';
import 'split_mix64.dart';

/// What happened on one real connection, recorded by [SocketChaosServer].
final class SocketConnectionRecord {
  /// Creates the record for connection [attempt].
  SocketConnectionRecord(this.attempt, this.lastEventId);

  /// Which connection, counted from zero.
  final int attempt;

  /// The `Last-Event-ID` header the client sent, if any.
  final String? lastEventId;

  /// Completes when the socket is fully closed, by either side.
  final Completer<void> closed = Completer<void>();

  /// Response-body bytes the server wrote, excluding HTTP framing.
  int bodyBytesSent = 0;
}

/// A real HTTP server on the loopback interface that serves a
/// [ScriptedServer] with hand-written chunked encoding, so it can really
/// destroy the socket in the middle of a body, a UTF-8 character or an HTTP
/// chunk header.
///
/// Uses real time, so a plan's stalls and slow opens must be shorter than
/// the client's timeouts in the test: [stallDuration] and [slowOpenDelay].
final class SocketChaosServer {
  SocketChaosServer._(
      this.plan, this._server, this.stallDuration, this.slowOpenDelay)
      : _scripted = ScriptedServer(plan);

  /// Starts a server for [plan] on an ephemeral loopback port.
  static Future<SocketChaosServer> start(
    ChaosPlan plan, {
    required Duration stallDuration,
    required Duration slowOpenDelay,
  }) async {
    final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    final chaos =
        SocketChaosServer._(plan, server, stallDuration, slowOpenDelay);
    server.listen(chaos._handle);
    return chaos;
  }

  /// The scenario being served.
  final ChaosPlan plan;

  /// How long a stalled connection stays silent before the server closes it.
  final Duration stallDuration;

  /// How long a slow open waits before answering.
  final Duration slowOpenDelay;

  final HttpServer _server;
  final ScriptedServer _scripted;

  /// One record per connection, in arrival order.
  final List<SocketConnectionRecord> connections = [];

  /// The URL to stream from.
  Uri get url => Uri.parse('http://127.0.0.1:${_server.port}/stream');

  /// Stops listening and destroys any connection still open.
  Future<void> close() => _server.close(force: true);

  Future<void> _handle(HttpRequest request) async {
    await request.drain<void>();
    final attempt = connections.length;
    final record =
        SocketConnectionRecord(attempt, request.headers.value('last-event-id'));
    connections.add(record);
    final fault = plan.faultFor(attempt);
    final socket = await request.response.detachSocket(writeHeaders: false);
    socket.setOption(SocketOption.tcpNoDelay, true);
    void markClosed() {
      if (!record.closed.isCompleted) record.closed.complete();
    }

    // `done` only tracks the write side, so watch the read side too: it ends
    // when the client closes the connection or the socket is destroyed.
    socket.listen(null,
        onDone: markClosed, onError: (Object _) => markClosed());
    unawaited(socket.done
        .then((_) {}, onError: (Object _) {})
        .whenComplete(markClosed));
    try {
      await _respond(socket, record, fault);
    } on SocketException {
      // The client went away first, e.g. after its own timeout; expected.
      socket.destroy();
    }
  }

  Future<void> _respond(Socket socket, SocketConnectionRecord record,
      ConnectionFault fault) async {
    switch (fault) {
      case RefuseConnection():
        socket.destroy();
        return;
      case RejectWithStatus(:final statusCode):
        const body = 'overloaded';
        socket.add(ascii.encode('HTTP/1.1 $statusCode Unavailable\r\n'
            'content-type: text/plain\r\ncontent-length: ${body.length}\r\n'
            'connection: close\r\n\r\n$body'));
        await socket.flush();
        await socket.close();
        return;
      case OpenPastDeadline():
        await Future<void>.delayed(slowOpenDelay);
        socket.destroy();
        return;
      case NoFault() ||
            DropConnection() ||
            CloseEarly() ||
            StallPastIdleTimeout() ||
            CorruptEvent():
        final wire = _scripted.respond(record.attempt, record.lastEventId);
        await _stream(socket, wire, fault, record);
    }
  }

  Future<void> _stream(Socket socket, WireLayout wire, ConnectionFault fault,
      SocketConnectionRecord record) async {
    final rng = SplitMix64(deriveSeed(plan.seed, 3000 + record.attempt));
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
    socket.add(ascii.encode('HTTP/1.1 200 OK\r\n'
        'content-type: text/event-stream; charset=utf-8\r\n'
        'cache-control: no-cache\r\n'
        'transfer-encoding: chunked\r\nconnection: close\r\n\r\n'));
    var offset = 0;
    while (offset < cut) {
      final end = (offset + rng.nextIntInRange(1, 40)).clamp(0, cut);
      await _writeChunk(socket, wire.bytes.sublist(offset, end));
      record.bodyBytesSent += end - offset;
      offset = end;
      if (rng.nextInt(4) == 0) {
        await Future<void>.delayed(Duration(milliseconds: rng.nextInt(3)));
      }
    }
    switch (fault) {
      case DropConnection():
        // Die mid-HTTP-chunk: a header promising bytes that never come, or
        // half a header.
        socket.add(ascii.encode(rng.nextInt(2) == 0 ? '1a\r\n' : '1'));
        await socket.flush();
        socket.destroy();
      case StallPastIdleTimeout():
        await Future<void>.delayed(stallDuration);
        socket.destroy();
      case NoFault() ||
            CloseEarly() ||
            CorruptEvent() ||
            RefuseConnection() ||
            RejectWithStatus() ||
            OpenPastDeadline():
        socket.add(ascii.encode('0\r\n\r\n')); // a clean HTTP end
        await socket.flush();
        await socket.close();
    }
  }

  Future<void> _writeChunk(Socket socket, List<int> bytes) async {
    socket
      ..add(ascii.encode('${bytes.length.toRadixString(16)}\r\n'))
      ..add(bytes)
      ..add(const [13, 10]);
    await socket.flush();
  }
}
