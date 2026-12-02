import 'split_mix64.dart';

/// Where in a connection's bytes a fault strikes, resolved against the actual
/// wire layout of that connection.
sealed class CutPoint {
  const CutPoint();
}

/// Any byte offset, `0` to the whole length, as a fraction in thousandths.
final class AnyByte extends CutPoint {
  /// Creates a cut at [permille] thousandths of the connection's length.
  const AnyByte(this.permille);

  /// Position in thousandths of the connection's length, `0`–`1000`.
  final int permille;

  @override
  String toString() => 'anyByte($permille‰)';
}

/// Strictly inside one event, never on its boundary.
final class InsideFrame extends CutPoint {
  /// Creates a cut inside the event at [framePermille], [innerPermille] of the
  /// way through it.
  const InsideFrame(this.framePermille, this.innerPermille);

  /// Which event, in thousandths of the event count.
  final int framePermille;

  /// How far into that event, in thousandths of its length.
  final int innerPermille;

  @override
  String toString() => 'insideFrame($framePermille‰, $innerPermille‰)';
}

/// Exactly after a complete event, before the completion event.
final class FrameBoundary extends CutPoint {
  /// Creates a cut after the event at [framePermille].
  const FrameBoundary(this.framePermille);

  /// Which event, in thousandths of the events before completion.
  final int framePermille;

  @override
  String toString() => 'frameBoundary($framePermille‰)';
}

/// What goes wrong on one connection attempt.
sealed class ConnectionFault {
  const ConnectionFault();

  /// Whether this fault ends the attempt with a retryable failure.
  bool get endsAttempt;
}

/// The connection delivers every event and completes.
final class NoFault extends ConnectionFault {
  /// Creates a fault-free connection.
  const NoFault();

  @override
  bool get endsAttempt => false;

  @override
  String toString() => 'noFault';
}

/// Opening the connection fails before any byte arrives.
final class RefuseConnection extends ConnectionFault {
  /// Creates a refused connection.
  const RefuseConnection();

  @override
  bool get endsAttempt => true;

  @override
  String toString() => 'refuseConnection';
}

/// The server answers with an HTTP error status.
final class RejectWithStatus extends ConnectionFault {
  /// Creates a rejection with [statusCode].
  const RejectWithStatus(this.statusCode);

  /// The HTTP status code returned, for example `503`.
  final int statusCode;

  @override
  bool get endsAttempt => true;

  @override
  String toString() => 'rejectWithStatus($statusCode)';
}

/// Opening takes longer than the client's opening deadline.
final class OpenPastDeadline extends ConnectionFault {
  /// Creates an opening that outlasts the deadline.
  const OpenPastDeadline();

  @override
  bool get endsAttempt => true;

  @override
  String toString() => 'openPastDeadline';
}

/// The connection fails with a network error after the bytes before [at].
final class DropConnection extends ConnectionFault {
  /// Creates a drop at [at].
  const DropConnection(this.at);

  /// Where the drop happens.
  final CutPoint at;

  @override
  bool get endsAttempt => true;

  @override
  String toString() => 'drop($at)';
}

/// The server closes the connection cleanly, early, after the bytes before
/// [at].
final class CloseEarly extends ConnectionFault {
  /// Creates an early clean close at [at].
  const CloseEarly(this.at);

  /// Where the close happens.
  final CutPoint at;

  @override
  bool get endsAttempt => true;

  @override
  String toString() => 'closeEarly($at)';
}

/// The connection goes silent, longer than the idle timeout, after the bytes
/// before [at].
final class StallPastIdleTimeout extends ConnectionFault {
  /// Creates a stall at [at].
  const StallPastIdleTimeout(this.at);

  /// Where the silence starts.
  final CutPoint at;

  @override
  bool get endsAttempt => true;

  @override
  String toString() => 'stall($at)';
}

/// How a server can break an event while still sending it.
enum Corruption {
  /// The blank line after the event is missing, merging it with the next.
  missingBlankLine,

  /// A carriage return, an SSE line terminator, appears inside the data line.
  strayCarriageReturn,

  /// The `id` field name is misspelled, so the event carries no ID.
  misspelledIdField,
}

/// The connection delivers everything, but one event is corrupted.
final class CorruptEvent extends ConnectionFault {
  /// Creates a corruption of the event at [framePermille].
  const CorruptEvent(
      this.framePermille, this.corruption, this.positionPermille);

  /// Which event, in thousandths of the event count.
  final int framePermille;

  /// What is wrong with it.
  final Corruption corruption;

  /// For [Corruption.strayCarriageReturn], where in the data line the
  /// carriage return goes, in thousandths of the line's length.
  final int positionPermille;

  @override
  bool get endsAttempt => false;

  @override
  String toString() =>
      'corrupt(${corruption.name}, frame $framePermille‰, at $positionPermille‰)';
}

/// The named bad-network scenarios the harness runs.
enum FaultProfile {
  /// Every byte arrives, split at arbitrary boundaries.
  boundarySplits,

  /// High latency before the first byte and long gaps between chunks.
  latencyAndGaps,

  /// The connection drops at an arbitrary byte, then recovers.
  dropMidStream,

  /// The server closes cleanly in the middle of an event, then recovers.
  truncatedEvent,

  /// The server closes cleanly between events, early, then recovers.
  cleanEarlyClose,

  /// Two to five failed attempts in a row, including a reconnect that fails
  /// to open, then recovery.
  repeatedReconnects,

  /// The server sends a malformed event.
  malformedSse,
}

/// One seeded chaos scenario: a pure function of ([profile], [seed]).
final class ChaosPlan {
  ChaosPlan._(this.profile, this.seed, this.tokenCount, this.faults,
      this.replayOverlaps, this.maxGapMilliseconds, this.firstByteLatencyMs);

  /// Builds the plan for [profile] and [seed]; the same inputs always give
  /// the same plan.
  factory ChaosPlan.generate(FaultProfile profile, int seed) {
    final rng = SplitMix64(deriveSeed(seed, profile.index + 1));
    final tokenCount = rng.nextIntInRange(3, 24);
    final faults = _faultsFor(profile, rng);
    final overlaps = [for (var i = 0; i <= faults.length; i++) rng.nextInt(4)];
    final isSlow = profile == FaultProfile.latencyAndGaps;
    return ChaosPlan._(
      profile,
      seed,
      tokenCount,
      faults,
      overlaps,
      isSlow ? 55000 : 30,
      isSlow ? rng.nextIntInRange(1000, 55000) : 0,
    );
  }

  /// Builds a hand-written plan with [faults], for a test that needs one
  /// exact scenario rather than a seeded one.
  factory ChaosPlan.custom({
    required int tokenCount,
    required List<ConnectionFault> faults,
    int seed = 0,
  }) =>
      ChaosPlan._(FaultProfile.boundarySplits, seed, tokenCount, faults,
          List.filled(faults.length + 1, 0), 30, 0);

  /// The scenario family.
  final FaultProfile profile;

  /// The seed that reproduces this plan.
  final int seed;

  /// How many answer tokens the server's generation contains.
  final int tokenCount;

  /// The fault for each connection attempt in order; attempts after these
  /// have no fault.
  final List<ConnectionFault> faults;

  /// For resume, how many already-seen events the server replays again on
  /// each attempt, to exercise deduplication.
  final List<int> replayOverlaps;

  /// Longest gap between two chunks, in milliseconds; stays under the
  /// client's idle timeout.
  final int maxGapMilliseconds;

  /// Delay before the first byte of each connection, in milliseconds.
  final int firstByteLatencyMs;

  /// Retries the client is given: exactly the number of attempts that fail.
  int get retryBudget => faults.where((f) => f.endsAttempt).length;

  /// The fault for connection attempt [attempt], counted from zero.
  ConnectionFault faultFor(int attempt) =>
      attempt < faults.length ? faults[attempt] : const NoFault();

  /// Events replayed again on connection [attempt] under resume.
  int replayOverlapFor(int attempt) =>
      attempt < replayOverlaps.length ? replayOverlaps[attempt] : 0;

  /// A one-line description to print when an assertion fails.
  String describe() =>
      'profile=${profile.name} seed=$seed tokens=$tokenCount faults=$faults';

  static List<ConnectionFault> _faultsFor(FaultProfile profile, SplitMix64 r) {
    CutPoint anyByte() => AnyByte(r.nextInt(1001));
    CutPoint inside() => InsideFrame(r.nextInt(1000), r.nextInt(1000));
    ConnectionFault openFailure() => r.pick<ConnectionFault>(const [
          RefuseConnection(),
          RejectWithStatus(503),
          OpenPastDeadline(),
        ]);
    switch (profile) {
      case FaultProfile.boundarySplits:
      case FaultProfile.latencyAndGaps:
        return const [];
      case FaultProfile.dropMidStream:
        return [DropConnection(anyByte())];
      case FaultProfile.truncatedEvent:
        return [CloseEarly(inside())];
      case FaultProfile.cleanEarlyClose:
        return [CloseEarly(FrameBoundary(r.nextInt(1000)))];
      case FaultProfile.repeatedReconnects:
        final count = r.nextIntInRange(2, 5);
        return [
          DropConnection(anyByte()),
          openFailure(), // a reconnect that itself fails
          for (var i = 2; i < count; i++)
            r.pick<ConnectionFault Function()>([
              () => DropConnection(anyByte()),
              () => CloseEarly(inside()),
              () => StallPastIdleTimeout(anyByte()),
              openFailure,
            ])(),
        ];
      case FaultProfile.malformedSse:
        return [
          CorruptEvent(
              r.nextInt(1000), r.pick(Corruption.values), r.nextInt(1000)),
        ];
    }
  }
}
