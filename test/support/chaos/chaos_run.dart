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
  int? interruptAfterStates,
  void Function(
          ChaosRun run, void Function() cancel, ResilientAiStreamClient client)?
      interrupt,
}) async {
  final time = FakeTime();
  final transport = ChaosTransport(plan, openTimeout: chaosOpenTimeout);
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
    );
    late final void Function() cancel;
    final subscription = client
        .stream(AiStreamRequest(url: Uri.parse('https://chaos.example/s')))
        .listen(
      (state) {
        run.states.add(state);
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
  problems.addAll(_progressionViolations(run));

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
List<String> _progressionViolations(ChaosRun run) {
  final problems = <String>[];
  var generation = 0;
  for (final state in run.states) {
    final text = state.snapshot.text;
    if (text.isEmpty) continue;
    final match = RegExp(r'^⟨g(\d+)·').firstMatch(text);
    if (match == null) {
      problems.add('text does not start with a token: ${_summarize(text)}');
      continue;
    }
    final g = int.parse(match.group(1)!);
    final full = scriptedGeneration(g, run.plan.tokenCount)
        .map((e) => e.token ?? '')
        .join();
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
