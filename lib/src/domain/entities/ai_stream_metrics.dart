import '../failures/ai_stream_failure.dart';
import 'ai_stream_usage.dart';

/// Returns a monotonic time in microseconds, for measuring a stream.
///
/// Only differences between readings are used, so any origin works. Inject
/// one in tests to make durations deterministic; by default each stream uses
/// its own [Stopwatch].
typedef AiStreamMetricsClock = int Function();

/// How a measured stream ended.
enum AiStreamOutcome {
  /// The provider's completion event was received.
  completed,

  /// The stream ended in `AiStreamFailed`; see [AiStreamMetrics.failure].
  failed,

  /// The caller cancelled the subscription, or the client was disposed.
  cancelled,

  /// A non-`AiStreamFailure` error, usually from caller-supplied code, was
  /// delivered on the state stream.
  errored,
}

/// Measurements of one `ResilientAiStreamClient.stream` call, delivered once,
/// when the stream ends, to the client's `onMetrics` callback.
///
/// A "token" here is one text delta event from the provider, not a model
/// token. Times are taken when an event is applied, before update coalescing,
/// so they describe the network and provider, not the UI frame rate.
final class AiStreamMetrics {
  /// Creates a measurement; the client builds these, tests may too.
  const AiStreamMetrics({
    required this.outcome,
    required this.failure,
    required this.retriedFailures,
    required this.totalDuration,
    required this.timeToFirstToken,
    required this.textDeltaCount,
    required this.meanTokenGap,
    required this.maxTokenGap,
    required this.bytesReceived,
    required this.bytesAfterReconnect,
    required this.framesAppliedAfterReconnect,
    required this.replayedFramesSkipped,
    required this.usage,
  });

  /// How the stream ended.
  final AiStreamOutcome outcome;

  /// The terminal failure when [outcome] is [AiStreamOutcome.failed],
  /// otherwise `null`. When retries ran out this is the
  /// `MaxRetriesExceededFailure`.
  final AiStreamFailure? failure;

  /// The failure that caused each reconnect, in order. Its length is
  /// [retryCount]; a failure that ended the stream without a retry is not
  /// included.
  final List<AiStreamFailure> retriedFailures;

  /// Number of reconnects the client actually made.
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

  /// SSE events whose content was applied after the first reconnect: the
  /// progress the stream made thanks to recovery.
  final int framesAppliedAfterReconnect;

  /// Events a resuming backend sent again that had already been applied, and
  /// were therefore skipped. Always `0` unless recovery is
  /// `StreamRecovery.resume`.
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
