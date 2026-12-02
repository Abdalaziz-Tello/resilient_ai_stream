// AiStreamMetrics, verified against the faults the harness actually injected:
// retry counts and causes from the fault plan, timings from the fake
// transport's delivery log. A metric that is not checked this way would be
// decoration.
//
// Reproduce:  CHAOS_SEED=17 dart test test/chaos_metrics_test.dart
import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:resilient_ai_stream/resilient_ai_stream.dart';
import 'package:test/test.dart';

import 'support/chaos/chaos_oracle.dart';
import 'support/chaos/chaos_plan.dart';
import 'support/chaos/chaos_run.dart';
import 'support/chaos/split_mix64.dart';

List<int> get _seeds {
  final single = Platform.environment['CHAOS_SEED'];
  if (single != null) return [int.parse(single)];
  final count = int.tryParse(Platform.environment['CHAOS_SEEDS'] ?? '') ?? 60;
  return List.generate(count, (i) => i);
}

String _describe(ChaosPlan plan, StreamRecovery mode) =>
    '${plan.describe()} mode=${mode.name}';

void main() {
  group('metrics match the injected faults', () {
    for (final profile in FaultProfile.values) {
      for (final mode in StreamRecovery.values) {
        test('${profile.name} / ${mode.name}', () async {
          final failures = <String>[];
          for (final seed in _seeds) {
            final plan = ChaosPlan.generate(profile, seed);
            final expected = predictOutcome(plan, mode, plan.retryBudget);
            final run = await runChaos(plan, mode,
                maxRetries: plan.retryBudget, isMeasured: true);
            final problems = [
              ...invariantViolations(run, expected),
              ...metricsViolations(run, expected),
            ];
            if (problems.isNotEmpty) {
              failures.add('${_describe(plan, mode)}\n  - '
                  '${problems.join('\n  - ')}');
            }
          }
          expect(failures, isEmpty, reason: failures.take(5).join('\n'));
        });
      }
    }
  });

  group('metrics when retries run out', () {
    for (final mode in [StreamRecovery.restart, StreamRecovery.resume]) {
      test('one retry too few / ${mode.name}', () async {
        final failures = <String>[];
        for (final seed in _seeds) {
          final plan =
              ChaosPlan.generate(FaultProfile.repeatedReconnects, seed);
          final budget = plan.retryBudget - 1;
          final expected = predictOutcome(plan, mode, budget);
          final run =
              await runChaos(plan, mode, maxRetries: budget, isMeasured: true);
          final problems = metricsViolations(run, expected);
          if (expected.end == ExpectedEnd.retriesExhausted &&
              run.metrics.length == 1 &&
              run.metrics.single.retryCount != budget) {
            problems.add('retryCount ${run.metrics.single.retryCount}, '
                'budget $budget');
          }
          if (problems.isNotEmpty) {
            failures.add('${_describe(plan, mode)}\n  - '
                '${problems.join('\n  - ')}');
          }
        }
        expect(failures, isEmpty, reason: failures.take(5).join('\n'));
      });
    }
  });

  group('metrics when the caller cancels mid-stream', () {
    for (final mode in StreamRecovery.values) {
      test('cancel / ${mode.name}', () async {
        final failures = <String>[];
        for (final seed in _seeds) {
          final plan =
              ChaosPlan.generate(FaultProfile.repeatedReconnects, seed);
          final point = SplitMix64(deriveSeed(seed, 77)).nextIntInRange(1, 6);
          Duration? cancelledAt;
          final run = await runChaos(plan, mode,
              maxRetries: plan.retryBudget,
              isMeasured: true,
              interruptAfterStates: point, interrupt: (run, cancel, client) {
            cancelledAt = run.time.elapsed;
            cancel();
          });
          final problems = <String>[];
          if (run.metrics.length != 1) {
            problems.add('metrics delivered ${run.metrics.length} times');
          } else {
            final m = run.metrics.single;
            final reconnects = run.states.whereType<AiStreamReconnecting>();
            // The stream may end before the cancel point, or the cancel may
            // arrive with the terminal state; neither is a cancel.
            final isRealCancel =
                cancelledAt != null && !run.states.last.isTerminal;
            if (isRealCancel) {
              if (m.outcome != AiStreamOutcome.cancelled) {
                problems.add('outcome ${m.outcome.name}, expected cancelled');
              }
              if (m.totalDuration != cancelledAt) {
                problems.add('totalDuration ${m.totalDuration}, cancelled '
                    'at $cancelledAt');
              }
            }
            if (m.retryCount != reconnects.length) {
              problems.add('retryCount ${m.retryCount}, '
                  '${reconnects.length} reconnecting states shown');
            }
          }
          if (problems.isNotEmpty) {
            failures.add('${_describe(plan, mode)} cancel after state $point'
                '\n  - ${problems.join('\n  - ')}');
          }
        }
        expect(failures, isEmpty, reason: failures.take(5).join('\n'));
      });
    }
  });

  test('turning metrics on does not change what the stream emits', () async {
    for (final seed in _seeds.take(30)) {
      for (final mode in StreamRecovery.values) {
        final plan = ChaosPlan.generate(FaultProfile.repeatedReconnects, seed);
        final off = await runChaos(plan, mode, maxRetries: plan.retryBudget);
        final on = await runChaos(plan, mode,
            maxRetries: plan.retryBudget, isMeasured: true);
        String trace(ChaosRun r) => [
              for (var i = 0; i < r.states.length; i++)
                '${r.stateTimes[i]} ${r.states[i].runtimeType} '
                    '${r.states[i].snapshot.text.length}',
            ].join('\n');
        expect(trace(on), trace(off), reason: _describe(plan, mode));
        expect(off.metrics, isEmpty);
      }
    }
  });

  test('a throwing onMetrics is reported to the zone and changes nothing',
      () async {
    final uncaught = <Object>[];
    final states = <AiStreamState>[];
    await runZonedGuarded(() async {
      final client = ResilientAiStreamClient(
        adapter: const ClaudeSseAdapter(),
        uiCoalesceInterval: Duration.zero,
        onMetrics: (_) => throw StateError('broken metrics sink'),
        transport: CustomCallbackTransport(
            onOpenStream: (_) async => Stream.value(
                utf8.encode('data: {"type":"content_block_delta","index":0,'
                    '"delta":{"type":"text_delta","text":"hi"}}\n\n'
                    'data: {"type":"message_stop"}\n\n'))),
      );
      await client
          .stream(AiStreamRequest(url: Uri.parse('https://x.example')))
          .forEach(states.add);
      await client.dispose();
    }, (e, _) => uncaught.add(e));
    expect(states.last, isA<AiStreamCompleted>());
    expect(states.last.snapshot.text, 'hi');
    expect(uncaught, hasLength(1));
    expect(uncaught.single, isA<StateError>());
  });
}
