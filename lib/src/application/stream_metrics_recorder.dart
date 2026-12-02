import '../domain/entities/ai_stream_metrics.dart';
import '../domain/entities/ai_stream_usage.dart';
import '../domain/failures/ai_stream_failure.dart';

/// Accumulates one stream's measurements; created only when metrics are on.
///
/// The per-event methods only read the clock and update integer fields, so
/// measuring allocates nothing per token. Times are stored as plain `int`
/// microseconds with `-1` meaning "not yet", because a nullable `int` field
/// would be boxed on every assignment.
final class StreamMetricsRecorder {
  /// Starts measuring now, using [clock] or a new [Stopwatch].
  StreamMetricsRecorder(AiStreamMetricsClock? clock)
      : _clock = clock ?? _stopwatchClock() {
    _startedAt = _clock();
  }

  static AiStreamMetricsClock _stopwatchClock() {
    final stopwatch = Stopwatch()..start();
    return () => stopwatch.elapsedMicroseconds;
  }

  final AiStreamMetricsClock _clock;
  int _startedAt = 0;
  int _firstTextAt = -1;
  int _lastTextAt = -1;
  int _textDeltaCount = 0;
  int _gapSum = 0;
  int _maxGap = -1;
  int _bytesReceived = 0;
  int _bytesAfterReconnect = 0;
  int _framesAppliedAfterReconnect = 0;
  int _replayedFramesSkipped = 0;
  bool _hasReconnected = false;
  bool _isReported = false;
  List<AiStreamFailure>? _retriedFailures;

  /// Records [byteCount] response bytes received.
  void onBytes(int byteCount) {
    _bytesReceived += byteCount;
    if (_hasReconnected) _bytesAfterReconnect += byteCount;
  }

  /// Records that one text delta was applied.
  void onTextDelta() {
    final now = _clock();
    if (_lastTextAt >= 0) {
      final gap = now - _lastTextAt;
      _gapSum += gap;
      if (gap > _maxGap) _maxGap = gap;
    } else {
      _firstTextAt = now;
    }
    _lastTextAt = now;
    _textDeltaCount++;
  }

  /// Records that one SSE event's content was applied.
  void onFrameApplied() {
    if (_hasReconnected) _framesAppliedAfterReconnect++;
  }

  /// Records that a replayed, already-applied event was skipped.
  void onReplaySkipped() => _replayedFramesSkipped++;

  /// Records a reconnect caused by [failure].
  void onRetry(AiStreamFailure failure) {
    (_retriedFailures ??= <AiStreamFailure>[]).add(failure);
    _hasReconnected = true;
  }

  /// Builds the final measurement once; returns `null` on later calls.
  AiStreamMetrics? finish(
    AiStreamOutcome outcome,
    AiStreamFailure? failure,
    AiStreamUsage? usage,
  ) {
    if (_isReported) return null;
    _isReported = true;
    final gaps = _textDeltaCount - 1;
    return AiStreamMetrics(
      outcome: outcome,
      failure: outcome == AiStreamOutcome.failed ? failure : null,
      retriedFailures: List.unmodifiable(_retriedFailures ?? const []),
      totalDuration: Duration(microseconds: _clock() - _startedAt),
      timeToFirstToken: _firstTextAt < 0
          ? null
          : Duration(microseconds: _firstTextAt - _startedAt),
      textDeltaCount: _textDeltaCount,
      meanTokenGap: gaps < 1 ? null : Duration(microseconds: _gapSum ~/ gaps),
      maxTokenGap: gaps < 1 ? null : Duration(microseconds: _maxGap),
      bytesReceived: _bytesReceived,
      bytesAfterReconnect: _bytesAfterReconnect,
      framesAppliedAfterReconnect: _framesAppliedAfterReconnect,
      replayedFramesSkipped: _replayedFramesSkipped,
      usage: usage,
    );
  }
}
