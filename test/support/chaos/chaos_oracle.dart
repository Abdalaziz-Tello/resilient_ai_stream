import 'package:resilient_ai_stream/resilient_ai_stream.dart';

import 'chaos_plan.dart';
import 'scripted_server.dart';

/// How a correct client's stream ends for a plan.
enum ExpectedEnd {
  /// The provider's completion event was applied.
  completed,

  /// A connection-level failure, not retried or out of retries.
  networkFailure,

  /// An HTTP error status, not retried or out of retries.
  httpFailure,

  /// A malformed event or a resume-contract violation; never retried.
  protocolFailure,

  /// Every retry was used up.
  retriesExhausted,
}

/// What a correct client must produce for one plan and recovery mode.
final class ChaosExpectation {
  /// Creates an expectation.
  const ChaosExpectation(this.end, this.text, this.lastEventIds, this.tally);

  /// How the stream ends.
  final ExpectedEnd end;

  /// The exact answer text in the terminal state.
  final String text;

  /// The `Last-Event-ID` header each connection must carry, in order; its
  /// length is the exact number of connections the client must open.
  final List<String?> lastEventIds;

  /// What a correct client must have counted along the way, for checking
  /// its metrics.
  final ExpectedTally tally;
}

/// Counts a correct client accumulates over a whole stream, derived from the
/// injected faults; the ground truth for `AiStreamMetrics`.
final class ExpectedTally {
  /// How each retried attempt failed, in order; its length is the number of
  /// reconnects.
  final List<ExpectedEnd> retriedEnds = [];

  /// Text delta events applied, across all attempts.
  int textDeltas = 0;

  /// Already-applied events a resuming server sent again and that were
  /// skipped.
  int replaysSkipped = 0;

  /// Events applied after the first reconnect.
  int framesAppliedAfterReconnect = 0;

  /// For each applied text delta in order: the connection it arrived on and
  /// the byte offset at which its event was complete.
  final List<({int attempt, int endOffset})> tokenArrivals = [];
}

/// Predicts the outcome of [plan] under [mode] for a client given
/// [maxRetries] retries, independently of the engine.
///
/// Derived only from the server's wire layout and the recovery rules in
/// doc/recovery-semantics.md: an event counts once its blank line has been
/// delivered; a corrupted event that is fully delivered must fail visibly;
/// `restart` discards the previous attempt; `resume` keeps it and skips
/// already-applied IDs.
ChaosExpectation predictOutcome(
    ChaosPlan plan, StreamRecovery mode, int maxRetries) {
  final server = ScriptedServer(plan);
  final headers = <String?>[];
  final applied = <int>{};
  var tokens = <String>[];
  String? lastId;
  var retriesUsed = 0;
  final tally = ExpectedTally();

  for (var attempt = 0;; attempt++) {
    final header = mode == StreamRecovery.resume ? lastId : null;
    headers.add(header);
    if (mode == StreamRecovery.restart) {
      applied.clear();
      tokens = <String>[];
    }
    final fault = plan.faultFor(attempt);
    final ExpectedEnd attemptEnd;
    switch (fault) {
      case RefuseConnection() || OpenPastDeadline():
        attemptEnd = ExpectedEnd.networkFailure;
      case RejectWithStatus():
        attemptEnd = ExpectedEnd.httpFailure;
      case NoFault() ||
            DropConnection() ||
            CloseEarly() ||
            StallPastIdleTimeout() ||
            CorruptEvent():
        final wire = server.respond(attempt, header);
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
        final walked = _walk(wire, cut, mode, applied, tokens, tally, attempt);
        lastId = walked.lastId ?? lastId;
        attemptEnd = walked.end;
    }
    final text = tokens.join();
    switch (attemptEnd) {
      case ExpectedEnd.completed ||
            ExpectedEnd.protocolFailure ||
            ExpectedEnd.retriesExhausted:
        return ChaosExpectation(attemptEnd, text, headers, tally);
      case ExpectedEnd.networkFailure || ExpectedEnd.httpFailure:
        if (mode == StreamRecovery.none) {
          return ChaosExpectation(attemptEnd, text, headers, tally);
        }
        if (++retriesUsed > maxRetries) {
          return ChaosExpectation(
              ExpectedEnd.retriesExhausted, text, headers, tally);
        }
        tally.retriedEnds.add(attemptEnd);
    }
  }
}

/// Walks one connection's events up to byte [cut], applying them to
/// [applied]/[tokens], and returns how the attempt ends.
({ExpectedEnd end, String? lastId}) _walk(
    WireLayout wire,
    int cut,
    StreamRecovery mode,
    Set<int> applied,
    List<String> tokens,
    ExpectedTally tally,
    int attempt) {
  String? lastId;
  for (var i = 0; i < wire.events.length; i++) {
    final event = wire.events[i];
    if (wire.eventEnds[i] > cut) break; // not fully delivered
    if (i == wire.corruptedOrdinal) {
      switch (wire.corruption!) {
        case Corruption.missingBlankLine:
          // Merged with the next event; visible once both have arrived.
          if (wire.eventEnds[i + 1] > cut) break;
          return (end: ExpectedEnd.protocolFailure, lastId: lastId);
        case Corruption.strayCarriageReturn:
          return (end: ExpectedEnd.protocolFailure, lastId: lastId);
        case Corruption.misspelledIdField:
          // Without its own ID the event cannot be deduplicated, which
          // resume must reject; other modes don't use IDs.
          if (mode == StreamRecovery.resume) {
            return (end: ExpectedEnd.protocolFailure, lastId: lastId);
          }
      }
      if (wire.corruption == Corruption.missingBlankLine) break;
    }
    final id = event.index + 1;
    // A replayed event is skipped and does not move the resume cursor.
    if (mode == StreamRecovery.resume && !applied.add(id)) {
      tally.replaysSkipped++;
      continue;
    }
    lastId = '$id';
    if (attempt > 0) tally.framesAppliedAfterReconnect++;
    if (event.token case final token?) {
      tokens.add(token);
      tally.textDeltas++;
      tally.tokenArrivals.add((attempt: attempt, endOffset: wire.eventEnds[i]));
    }
    if (event.isCompletion) return (end: ExpectedEnd.completed, lastId: lastId);
  }
  // Ended without completing: dropped, closed early, or idle.
  return (end: ExpectedEnd.networkFailure, lastId: lastId);
}

/// Returns whether [failure] matches [end].
bool failureMatches(AiStreamFailure failure, ExpectedEnd end) => switch (end) {
      ExpectedEnd.networkFailure => failure is NetworkStreamFailure,
      ExpectedEnd.httpFailure => failure is HttpStatusStreamFailure,
      ExpectedEnd.protocolFailure => failure is ProtocolParseStreamFailure,
      ExpectedEnd.retriesExhausted => failure is MaxRetriesExceededFailure,
      ExpectedEnd.completed => false,
    };
