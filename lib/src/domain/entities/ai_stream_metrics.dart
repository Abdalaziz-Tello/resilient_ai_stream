import '../failures/ai_stream_failure.dart';
import 'ai_stream_usage.dart';

/// Returns a monotonic time in microseconds, for measuring a stream.
///
/// Only differences between readings are used, so any origin works. Inject
/// one in tests to make durations deterministic; by default each stream uses
/// its own [Stopwatch].
typedef AiStreamMetricsClock = int Function();

/// How a measured stream ended.
///
/// New values may be added in a minor release, when the client gains a new
/// way for a stream to end. Code that switches on this enum should handle
/// unknown values, for example with a `default` branch.
enum AiStreamOutcome {
  /// The stream completed: the provider's completion event arrived, or, with
  /// `allowCompletionOnEof: true`, the response ended.
  completed,

  /// The stream ended in `AiStreamFailed`; see [AiStreamMetrics.failure].
  /// This includes calling `stream()` on a client that was already disposed.
  failed,

  /// The caller cancelled the subscription, or the client was disposed while
  /// the stream was running.
  cancelled,

  /// A non-`AiStreamFailure` error, usually from caller-supplied code, was
  /// delivered on the state stream.
  errored,
}

/// Measurements of one `ResilientAiStreamClient.stream` call, delivered once,
/// after the stream has ended, to the client's `onMetrics` callback.
///
/// A "token" here is one text delta event from the provider, not a model
/// token. Times are taken when an event is applied, before update coalescing,
/// so they describe the network and provider, not the UI frame rate.
final class AiStreamMetrics {
  /// Creates a measurement. The client builds these; tests may too.
  ///
  /// Only [outcome] is required, so that fields added in later releases do
  /// not break code that constructs one; every other field defaults to
  /// "nothing measured".
  const AiStreamMetrics({
    required this.outcome,
    this.failure,
    this.retriedFailures = const [],
    this.totalDuration = Duration.zero,
    this.timeToFirstToken,
    this.textDeltaCount = 0,
    this.meanTokenGap,
    this.maxTokenGap,
    this.bytesReceived = 0,
    this.bytesAfterReconnect = 0,
    this.framesAppliedAfterReconnect = 0,
    this.replayedFramesSkipped = 0,
    this.usage,
  });

  /// How the stream ended.
  final AiStreamOutcome outcome;

  /// The terminal failure when [outcome] is [AiStreamOutcome.failed],
  /// otherwise `null`. When retries ran out this is the
  /// `MaxRetriesExceededFailure`.
  final AiStreamFailure? failure;

  /// The failure that caused each reconnect, in order. Its length is
  /// [retryCount]. A failure that ended the stream without a retry is not
  /// included, and neither is one whose reconnect was cancelled before the
  /// new connection was requested.
  final List<AiStreamFailure> retriedFailures;

  /// Number of reconnects the client actually made: each one requested a new
  /// connection from the transport.
  int get retryCount => retriedFailures.length;

  /// From the start of the stream (when it was listened to) to its end,
  /// including any time spent waiting to reconnect.
  final Duration totalDuration;

  /// From the start of the stream to the first text delta, or `null` if none
  /// arrived. With `StreamRecovery.restart` this is the first text delta of
  /// any attempt, even if a later restart discarded it.
  final Duration? timeToFirstToken;

  /// Text delta events applied, across all attempts.
  final int textDeltaCount;

  /// Average time between consecutive text deltas, or `null` with fewer than
  /// two. Gaps that span a reconnect are included: they are what the user saw.
  final Duration? meanTokenGap;

  /// Longest time between two consecutive text deltas, or `null` with fewer
  /// than two.
  final Duration? maxTokenGap;

  /// Response-body bytes received from the transport, across all attempts.
  final int bytesReceived;

  /// Of [bytesReceived], the bytes received after the first reconnect.
  final int bytesAfterReconnect;

  /// SSE events applied, without error, after the first reconnect: the
  /// progress the stream made thanks to recovery.
  final int framesAppliedAfterReconnect;

  /// Events skipped because an event with the same SSE ID had already been
  /// applied: in practice, events a resuming backend sent again. Always `0`
  /// unless recovery is `StreamRecovery.resume`.
  final int replayedFramesSkipped;

  /// Token usage exactly as the provider reported it, or `null` if it sent
  /// none. Passed through untouched; this package never estimates cost.
  final AiStreamUsage? usage;

  @override
  String toString() => 'AiStreamMetrics(${outcome.name}, retries: '
      '$retryCount, timeToFirstToken: $timeToFirstToken, '
      'textDeltas: $textDeltaCount, maxTokenGap: $maxTokenGap, '
      'total: $totalDuration)';
}
