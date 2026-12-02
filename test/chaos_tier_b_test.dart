// Tier B of the bad-network harness: the same seeded plans, served by a real
// HTTP server on the loopback interface that genuinely destroys sockets, read
// through the real dart:io transport. Catches what a fake transport cannot:
// HttpClient behaviour, chunked encoding, and a socket dying mid-character or
// mid-chunk-header. Offline, real time.
//
// Reproduce:  CHAOS_SEED=3 dart test test/chaos_tier_b_test.dart
@TestOn('vm')
library;

import 'dart:async';
import 'dart:io';

import 'package:resilient_ai_stream/resilient_ai_stream.dart';
import 'package:test/test.dart';

import 'support/chaos/chaos_oracle.dart';
import 'support/chaos/chaos_plan.dart';
import 'support/chaos/chaos_run.dart';
import 'support/chaos/split_mix64.dart';
import 'support/chaos/socket_chaos_server.dart';

// Real time, so the client's timeouts are short and the server's stalls and
// slow opens just longer.
const _clientTimeout = Duration(milliseconds: 400);
const _beyondTimeout = Duration(milliseconds: 600);

List<int> get _seeds {
  final single = Platform.environment['CHAOS_SEED'];
  if (single != null) return [int.parse(single)];
  final count =
      int.tryParse(Platform.environment['CHAOS_SOCKET_SEEDS'] ?? '') ?? 12;
  return List.generate(count, (i) => i);
}

Future<List<String>> _runOnSocket(ChaosPlan plan, StreamRecovery mode) async {
  final server = await SocketChaosServer.start(plan,
      stallDuration: _beyondTimeout, slowOpenDelay: _beyondTimeout);
  final uncaught = <Object>[];
  final states = <AiStreamState>[];
  final metrics = <AiStreamMetrics>[];
  final client = ResilientAiStreamClient(
    onMetrics: metrics.add,
    adapter: const ClaudeSseAdapter(),
    recovery: mode,
    retryPolicy: ExponentialBackoffPolicy(
        maxRetries: plan.retryBudget,
        initialDelay: const Duration(milliseconds: 5)),
    openTimeout: _clientTimeout,
    idleTimeout: _clientTimeout,
    uiCoalesceInterval: Duration.zero,
  );
  await runZonedGuarded(
    () => client
        .stream(AiStreamRequest(url: server.url))
        .forEach(states.add)
        .timeout(const Duration(seconds: 20)),
    (e, _) => uncaught.add(e),
  );
  await client.dispose();
  await Future<void>.delayed(Duration.zero); // onMetrics runs after close
  final expected = predictOutcome(plan, mode, plan.retryBudget);
  final problems = <String>[
    if (uncaught.isNotEmpty) 'uncaught errors: $uncaught',
  ];
  final cursors = [for (final c in server.connections) c.lastEventId];
  if (cursors.join('|') != expected.lastEventIds.join('|') ||
      cursors.length != expected.lastEventIds.length) {
    problems.add('cursors $cursors, expected ${expected.lastEventIds}');
  }
  final last = states.isEmpty ? null : states.last;
  switch (last) {
    case AiStreamCompleted():
      if (expected.end != ExpectedEnd.completed) {
        problems.add('completed, expected ${expected.end.name}');
      }
    case AiStreamFailed(:final failure):
      if (!failureMatches(failure, expected.end)) {
        problems.add('failed with ${failure.runtimeType} '
            '(${failure.message}), expected ${expected.end.name}');
      }
    case null ||
          AiStreamConnecting() ||
          AiStreamSearchingKnowledgeBase() ||
          AiStreamThinking() ||
          AiStreamStreaming() ||
          AiStreamReconnecting():
      problems.add('ended in non-terminal ${last.runtimeType}');
  }
  if (last != null && last.snapshot.text != expected.text) {
    problems.add('text has ${last.snapshot.text.length} chars, expected '
        '${expected.text.length}');
  }
  problems
    ..addAll(tokenProgressionViolations(states, plan.tokenCount))
    ..addAll(_socketMetricsViolations(metrics, expected, server, plan));
  // Every socket must be closed once the client is disposed.
  try {
    await Future.wait(server.connections.map((c) => c.closed.future))
        .timeout(const Duration(seconds: 5));
  } on TimeoutException {
    problems.add('a socket was left open after dispose');
  }
  await server.close();
  return problems;
}

void main() {
  const profiles = [
    FaultProfile.boundarySplits,
    FaultProfile.dropMidStream,
    FaultProfile.truncatedEvent,
    FaultProfile.cleanEarlyClose,
    FaultProfile.repeatedReconnects,
    FaultProfile.malformedSse,
  ];
  for (final profile in profiles) {
    for (final mode in StreamRecovery.values) {
      test('real socket: ${profile.name} / ${mode.name}', () async {
        final failures = <String>[];
        for (final seed in _seeds) {
          final plan = ChaosPlan.generate(profile, seed);
          final problems = await _runOnSocket(plan, mode);
          if (problems.isNotEmpty) {
            failures.add('${plan.describe()} mode=${mode.name}\n  - '
                '${problems.join('\n  - ')}');
          }
        }
        expect(failures, isEmpty, reason: failures.take(5).join('\n'));
      }, timeout: const Timeout(Duration(minutes: 3)));
    }
  }

  for (final mode in StreamRecovery.values) {
    test(
        'real socket: cancelling mid-stream makes the client close it / '
        '${mode.name}', () async {
      for (final seed in _seeds) {
        // The server stalls for 5 s partway through, so a socket closed
        // within 1 s of the cancel can only have been closed by the client.
        final rng = SplitMix64(deriveSeed(seed, 91));
        final plan = ChaosPlan.custom(
            seed: seed,
            tokenCount: rng.nextIntInRange(5, 20),
            faults: [
              StallPastIdleTimeout(AnyByte(rng.nextIntInRange(400, 800)))
            ]);
        final server = await SocketChaosServer.start(plan,
            stallDuration: const Duration(seconds: 5),
            slowOpenDelay: _beyondTimeout);
        final metrics = <AiStreamMetrics>[];
        final client = ResilientAiStreamClient(
            adapter: const ClaudeSseAdapter(),
            recovery: mode,
            uiCoalesceInterval: Duration.zero,
            onMetrics: metrics.add);
        final firstText = Completer<void>();
        final subscription =
            client.stream(AiStreamRequest(url: server.url)).listen((state) {
          if (state is AiStreamStreaming && !firstText.isCompleted) {
            firstText.complete();
          }
        });
        await firstText.future.timeout(const Duration(seconds: 5));
        final cancelledAt = DateTime.now();
        await subscription.cancel();
        await server.connections.single.closed.future
            .timeout(const Duration(seconds: 1));
        final reason = '${plan.describe()} mode=${mode.name}';
        expect(DateTime.now().difference(cancelledAt),
            lessThan(const Duration(seconds: 1)),
            reason: reason);
        expect(server.connections, hasLength(1),
            reason: 'no reconnect; $reason');
        await client.dispose();
        await Future<void>.delayed(Duration.zero);
        expect(metrics.single.outcome, AiStreamOutcome.cancelled,
            reason: reason);
        expect(metrics.single.retryCount, 0, reason: reason);
        await server.close();
      }
    }, timeout: const Timeout(Duration(minutes: 3)));
  }
}

/// Checks the counts in the single `AiStreamMetrics` against the oracle and
/// the bytes the server wrote. Timings are not checked: this tier runs in
/// real time.
List<String> _socketMetricsViolations(List<AiStreamMetrics> metrics,
    ChaosExpectation expected, SocketChaosServer server, ChaosPlan plan) {
  if (metrics.length != 1) {
    return ['metrics delivered ${metrics.length} times, expected once'];
  }
  final m = metrics.single;
  final tally = expected.tally;
  final isCompleted = expected.end == ExpectedEnd.completed;
  final sent =
      server.connections.fold<int>(0, (sum, c) => sum + c.bodyBytesSent);
  return [
    if (m.outcome !=
        (isCompleted ? AiStreamOutcome.completed : AiStreamOutcome.failed))
      'metrics outcome ${m.outcome.name}, expected ${expected.end.name}',
    if (m.retryCount != tally.retriedEnds.length)
      'metrics retryCount ${m.retryCount}, injected '
          '${tally.retriedEnds.length}',
    for (var i = 0;
        i < m.retriedFailures.length && i < tally.retriedEnds.length;
        i++)
      if (!failureMatches(m.retriedFailures[i], tally.retriedEnds[i]))
        'metrics retry $i caused by ${m.retriedFailures[i].runtimeType}, '
            'injected ${tally.retriedEnds[i].name}',
    if (m.textDeltaCount != tally.textDeltas)
      'metrics textDeltaCount ${m.textDeltaCount}, expected '
          '${tally.textDeltas}',
    if (m.replayedFramesSkipped != tally.replaysSkipped)
      'metrics replayedFramesSkipped ${m.replayedFramesSkipped}, expected '
          '${tally.replaysSkipped}',
    if (m.framesAppliedAfterReconnect != tally.framesAppliedAfterReconnect)
      'metrics framesAppliedAfterReconnect ${m.framesAppliedAfterReconnect}, '
          'expected ${tally.framesAppliedAfterReconnect}',
    // A rejected (malformed) stream stops being read at the rejection, at a
    // point TCP's read boundaries make unpredictable; every other stream is
    // read to the last byte sent.
    if (expected.end == ExpectedEnd.protocolFailure
        ? m.bytesReceived > sent
        : m.bytesReceived != sent)
      'metrics bytesReceived ${m.bytesReceived}, server sent $sent',
    if (isCompleted &&
        (m.usage?.inputTokens != 12 ||
            m.usage?.outputTokens != plan.tokenCount))
      'metrics usage ${m.usage}, server sent input 12 and output '
          '${plan.tokenCount}',
  ];
}
