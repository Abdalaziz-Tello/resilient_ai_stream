import 'dart:async';

import 'package:resilient_ai_stream/resilient_ai_stream.dart';

import 'chaos_oracle.dart';
import 'chaos_plan.dart';
import 'chaos_transport.dart';
import 'fake_time.dart';
import 'scripted_server.dart';

/// The client's opening deadline in every chaos run.
const chaosOpenTimeout = Duration(seconds: 30);

/// The client's idle timeout in every chaos run.
const chaosIdleTimeout = Duration(seconds: 60);

/// Everything observed while one plan ran through the real client.
final class ChaosRun {
  ChaosRun._(this.plan, this.mode, this.time, this.transport);

  /// The scenario that ran.
  final ChaosPlan plan;

  /// The recovery mode the client used.
  final StreamRecovery mode;

  /// The fake clock it ran under.
  final FakeTime time;

  /// The fake transport, with its per-connection records.
  final ChaosTransport transport;

  /// Every state the client emitted, in order.
  final List<AiStreamState> states = [];

  /// Errors delivered on the state stream (a correct run has none).
  final List<Object> streamErrors = [];

  /// Whether the state stream delivered its done event.
  bool isDone = false;

  /// Whether `dispose()` completed.
  bool isDisposed = false;

  /// The fake time at which each entry of [states] arrived.
  final List<Duration> stateTimes = [];

  /// Every measurement delivered to `onMetrics` (a correct run has one).
  final List<AiStreamMetrics> metrics = [];
}

/// Runs [plan] through a [ResilientAiStreamClient] under [mode] with
/// [maxRetries] retries, in fake time, then disposes the client.
///
/// [interruptAfterStates], when set, makes [interrupt] run as soon as that
/// many states have been emitted (used for mid-stream cancel and dispose).
Future<ChaosRun> runChaos(
  ChaosPlan plan,
  StreamRecovery mode, {
  required int maxRetries,
  bool isMeasured = false,
  int? interruptAfterStates,
  void Function(
          ChaosRun run, void Function() cancel, ResilientAiStreamClient client)?
      interrupt,
}) async {
  final time = FakeTime();
  final transport = ChaosTransport(plan,
      openTimeout: chaosOpenTimeout, now: () => time.elapsed);
  final run = ChaosRun._(plan, mode, time, transport);
  late final ResilientAiStreamClient client;
  time.run(() {
    client = ResilientAiStreamClient(
      adapter: const ClaudeSseAdapter(),
      transport: transport,
      recovery: mode,
      retryPolicy: ExponentialBackoffPolicy(maxRetries: maxRetries),
      openTimeout: chaosOpenTimeout,
      idleTimeout: chaosIdleTimeout,
      onMetrics: isMeasured ? run.metrics.add : null,
      metricsClock: () => time.elapsed.inMicroseconds,
    );
    late final void Function() cancel;
    final subscription = client
        .stream(AiStreamRequest(url: Uri.parse('https://chaos.example/s')))
        .listen(
      (state) {
        run.states.add(state);
        run.stateTimes.add(time.elapsed);
        if (run.states.length == interruptAfterStates) {
          interrupt?.call(run, cancel, client);
        }
      },
      onError: run.streamErrors.add,
      onDone: () => run.isDone = true,
    );
    cancel = () => subscription.cancel();
  });
  await time.advanceUntil(() => run.isDone);
  time.run(() {
    // Completion is observed through isDisposed, checked by the caller.
    unawaited(client.dispose().then((_) => run.isDisposed = true));
  });
  await time.advanceUntilIdle();
  return run;
}

/// Returns every way [run] breaks the invariants, or an empty list.
///
/// Checks the terminal state and exact text against [expected], the exact
/// connections and resume cursors, that no intermediate state ever shows a
/// lost, duplicated or reordered token, and that nothing outlives the stream.
List<String> invariantViolations(ChaosRun run, ChaosExpectation expected) {
  final problems = <String>[];
  void check(bool holds, String problem) {
    if (!holds) problems.add(problem);
  }

  check(run.time.uncaughtErrors.isEmpty,
      'uncaught errors: ${run.time.uncaughtErrors}');
  check(run.streamErrors.isEmpty, 'errors on the stream: ${run.streamErrors}');
  check(run.isDone, 'state stream never closed');
  final cursors = [for (final c in run.transport.connections) c.lastEventId];
  check(_listEquals(cursors, expected.lastEventIds),
      'connections/cursors $cursors, expected ${expected.lastEventIds}');
  if (run.states.isEmpty) return problems..add('no state emitted');

  final last = run.states.last;
  switch (last) {
    case AiStreamCompleted():
      check(expected.end == ExpectedEnd.completed,
          'completed, expected ${expected.end.name}');
      check(last.snapshot.finishReason == 'end_turn',
          'finishReason ${last.snapshot.finishReason}');
    case AiStreamFailed(:final failure):
      check(
          failureMatches(failure, expected.end),
          'failed with ${failure.runtimeType} (${failure.message}), '
          'expected ${expected.end.name}');
    case AiStreamConnecting() ||
          AiStreamSearchingKnowledgeBase() ||
          AiStreamThinking() ||
          AiStreamStreaming() ||
          AiStreamReconnecting():
      problems.add('ended in non-terminal ${last.runtimeType}');
  }
  check(
      last.snapshot.text == expected.text,
      'text ${_summarize(last.snapshot.text)}\n'
      '   expected ${_summarize(expected.text)}');
  problems.addAll(tokenProgressionViolations(run.states, run.plan.tokenCount));

  check(run.transport.aliveSubscriptionCount == 0,
      '${run.transport.aliveSubscriptionCount} byte subscriptions left alive');
  check(run.time.pendingTimerCount == 0,
      '${run.time.pendingTimerCount} timers left pending');
  check(run.transport.connections.every((c) => c.isAbortSignalled),
      'a connection was never told to abort');
  check(run.isDisposed && run.transport.isClosed, 'transport not closed');
  return problems;
}

/// Every emitted text must be tokens 1..k of one generation, in order, and
/// generations may only move forward.
/// Returns every emitted state whose text is not tokens 1..k of a single
/// generation (of [tokenCount] tokens) in order, or that goes back to an
/// earlier generation: a lost, duplicated or reordered token at any moment.
List<String> tokenProgressionViolations(
    List<AiStreamState> states, int tokenCount) {
  final problems = <String>[];
  var generation = 0;
  for (final state in states) {
    final text = state.snapshot.text;
    if (text.isEmpty) continue;
    final match = RegExp(r'^⟨g(\d+)·').firstMatch(text);
    if (match == null) {
      problems.add('text does not start with a token: ${_summarize(text)}');
      continue;
    }
    final g = int.parse(match.group(1)!);
    final full =
        scriptedGeneration(g, tokenCount).map((e) => e.token ?? '').join();
    if (!full.startsWith(text)) {
      problems.add('${state.runtimeType} shows a lost, duplicated or '
          'reordered token: ${_summarize(text)}');
    }
    if (g < generation) problems.add('went back to generation $g');
    generation = g;
  }
  return problems;
}

bool _listEquals(List<String?> a, List<String?> b) {
  if (a.length != b.length) return false;
  for (var i = 0; i < a.length; i++) {
    if (a[i] != b[i]) return false;
  }
  return true;
}

String _summarize(String text) {
  final ids = RegExp(r'g(\d+)·(\d+)')
      .allMatches(text)
      .map((m) => '${m.group(1)}.${int.parse(m.group(2)!)}')
      .join(' ');
  return '[$ids] (${text.length} chars)';
}

/// Returns every way [run]'s single `AiStreamMetrics` differs from what the
/// injected faults imply, or an empty list.
///
/// Counts come from the oracle's [ChaosExpectation.tally]; byte counts and
/// times come from the fake transport, which recorded every chunk it
/// delivered and the fake time it did so.
List<String> metricsViolations(ChaosRun run, ChaosExpectation expected) {
  if (run.metrics.length != 1) {
    return ['metrics delivered ${run.metrics.length} times, expected once'];
  }
  final m = run.metrics.single;
  final tally = expected.tally;
  final connections = run.transport.connections;
  final problems = <String>[];
  void check(bool holds, String problem) {
    if (!holds) problems.add('metrics: $problem');
  }

  final isCompleted = expected.end == ExpectedEnd.completed;
  check(
      m.outcome ==
          (isCompleted ? AiStreamOutcome.completed : AiStreamOutcome.failed),
      'outcome ${m.outcome.name}, expected ${expected.end.name}');
  check(
      isCompleted
          ? m.failure == null
          : m.failure != null && failureMatches(m.failure!, expected.end),
      'failure ${m.failure.runtimeType}, expected ${expected.end.name}');
  check(m.retryCount == tally.retriedEnds.length,
      'retryCount ${m.retryCount}, injected ${tally.retriedEnds.length}');
  for (var i = 0;
      i < m.retriedFailures.length && i < tally.retriedEnds.length;
      i++) {
    check(
        failureMatches(m.retriedFailures[i], tally.retriedEnds[i]),
        'retry $i caused by ${m.retriedFailures[i].runtimeType}, injected '
        '${tally.retriedEnds[i].name}');
  }
  check(m.textDeltaCount == tally.textDeltas,
      'textDeltaCount ${m.textDeltaCount}, expected ${tally.textDeltas}');
  check(
      m.replayedFramesSkipped == tally.replaysSkipped,
      'replayedFramesSkipped ${m.replayedFramesSkipped}, '
      'expected ${tally.replaysSkipped}');
  check(
      m.framesAppliedAfterReconnect == tally.framesAppliedAfterReconnect,
      'framesAppliedAfterReconnect ${m.framesAppliedAfterReconnect}, '
      'expected ${tally.framesAppliedAfterReconnect}');

  final bytes = connections.fold<int>(0, (sum, c) => sum + c.bytesDelivered);
  final bytesLater =
      connections.skip(1).fold<int>(0, (sum, c) => sum + c.bytesDelivered);
  check(m.bytesReceived == bytes,
      'bytesReceived ${m.bytesReceived}, delivered $bytes');
  check(m.bytesAfterReconnect == bytesLater,
      'bytesAfterReconnect ${m.bytesAfterReconnect}, delivered $bytesLater');

  final arrivals = [
    for (final a in tally.tokenArrivals)
      connections[a.attempt]
          .deliveries
          .firstWhere((d) => d.endOffset >= a.endOffset)
          .at,
  ];
  check(
      m.timeToFirstToken == (arrivals.isEmpty ? null : arrivals.first),
      'timeToFirstToken ${m.timeToFirstToken}, first token arrived '
      '${arrivals.isEmpty ? null : arrivals.first}');
  if (arrivals.length >= 2) {
    var maxGap = Duration.zero;
    for (var i = 1; i < arrivals.length; i++) {
      final gap = arrivals[i] - arrivals[i - 1];
      if (gap > maxGap) maxGap = gap;
    }
    final meanMicros = (arrivals.last - arrivals.first).inMicroseconds ~/
        (arrivals.length - 1);
    check(
        m.maxTokenGap == maxGap,
        'maxTokenGap ${m.maxTokenGap}, '
        'actual $maxGap');
    check(m.meanTokenGap == Duration(microseconds: meanMicros),
        'meanTokenGap ${m.meanTokenGap}, actual ${meanMicros}us');
  } else {
    check(m.maxTokenGap == null && m.meanTokenGap == null,
        'gaps reported with fewer than two tokens');
  }
  if (isCompleted) {
    // Ground truth from the transport: the stream ends the moment the last
    // byte, which carries the completion event, is delivered.
    final lastByteAt = connections.last.deliveries.last.at;
    check(
        m.totalDuration == lastByteAt,
        'totalDuration ${m.totalDuration}, last byte delivered at '
        '$lastByteAt');
  } else {
    // A failure ends at a timeout or backoff decision inside the client, for
    // which the transport has no record; compare with when the terminal
    // state reached the listener.
    check(
        m.totalDuration == run.stateTimes.last,
        'totalDuration ${m.totalDuration}, terminal state at '
        '${run.stateTimes.last}');
  }

  final usage = run.states.last.snapshot.usage;
  check(
      m.usage?.inputTokens == usage?.inputTokens &&
          m.usage?.outputTokens == usage?.outputTokens,
      'usage ${m.usage}, stream reported $usage');
  if (isCompleted) {
    // What the scripted server put in message_start and message_delta.
    check(
        m.usage?.inputTokens == 12 &&
            m.usage?.outputTokens == run.plan.tokenCount,
        'usage ${m.usage}, server sent input 12 and output '
        '${run.plan.tokenCount}');
  }
  return problems;
}
