// Tier A of the bad-network harness: a scripted fake transport applies seeded
// fault profiles to a real ResilientAiStreamClient, in fake time, offline.
//
// Reproduce one failing seed:  CHAOS_SEED=17 dart test test/chaos_tier_a_test.dart
// Run more seeds:              CHAOS_SEEDS=500 dart test test/chaos_tier_a_test.dart
import 'dart:io';

import 'package:resilient_ai_stream/resilient_ai_stream.dart';
import 'package:test/test.dart';

import 'support/chaos/chaos_oracle.dart';
import 'support/chaos/chaos_plan.dart';
import 'support/chaos/chaos_run.dart';
import 'support/chaos/split_mix64.dart';

/// Seeds every profile runs with: one seed from `CHAOS_SEED`, or `0` up to
/// `CHAOS_SEEDS` (default 60).
List<int> get chaosSeeds {
  final single = Platform.environment['CHAOS_SEED'];
  if (single != null) return [int.parse(single)];
  final count = int.tryParse(Platform.environment['CHAOS_SEEDS'] ?? '') ?? 60;
  return List.generate(count, (i) => i);
}

String _reproduce(ChaosPlan plan, StreamRecovery mode) =>
    '${plan.describe()} mode=${mode.name}\n'
    '  reproduce: CHAOS_SEED=${plan.seed} dart test '
    'test/chaos_tier_a_test.dart -N "${plan.profile.name} / ${mode.name}"';

void main() {
  group('the assembled answer equals the original token sequence', () {
    for (final profile in FaultProfile.values) {
      for (final mode in StreamRecovery.values) {
        test('${profile.name} / ${mode.name}', () async {
          final failures = <String>[];
          for (final seed in chaosSeeds) {
            final plan = ChaosPlan.generate(profile, seed);
            final run =
                await runChaos(plan, mode, maxRetries: plan.retryBudget);
            final problems = invariantViolations(
                run, predictOutcome(plan, mode, plan.retryBudget));
            if (problems.isNotEmpty) {
              failures.add('${_reproduce(plan, mode)}\n  - '
                  '${problems.join('\n  - ')}');
            }
          }
          expect(failures, isEmpty,
              reason: '${failures.length} of ${chaosSeeds.length} seeds '
                  'broke the invariant:\n${failures.take(5).join('\n')}');
        });
      }
    }
  });

  group('running out of retries keeps the answer so far', () {
    for (final mode in [StreamRecovery.restart, StreamRecovery.resume]) {
      test('repeatedReconnects with one retry too few / ${mode.name}',
          () async {
        final failures = <String>[];
        var exhaustingPlans = 0;
        for (final seed in chaosSeeds) {
          final plan =
              ChaosPlan.generate(FaultProfile.repeatedReconnects, seed);
          final budget = plan.retryBudget - 1;
          final expected = predictOutcome(plan, mode, budget);
          // A fault placed after the last byte lets that attempt complete, so
          // not every plan runs out of retries; the oracle says which do.
          if (expected.end == ExpectedEnd.retriesExhausted) exhaustingPlans++;
          final problems = invariantViolations(
              await runChaos(plan, mode, maxRetries: budget), expected);
          if (problems.isNotEmpty) {
            failures.add('${_reproduce(plan, mode)}\n  - '
                '${problems.join('\n  - ')}');
          }
        }
        expect(failures, isEmpty, reason: failures.take(5).join('\n'));
        if (chaosSeeds.length >= 20) {
          // Guards against a generator change that makes this test vacuous.
          expect(exhaustingPlans, greaterThan(chaosSeeds.length * 3 ~/ 4),
              reason: 'too few plans actually exhaust their retries');
        }
      });
    }
  });

  group('cancelling or disposing mid-stream leaves nothing alive', () {
    for (final action in ['cancel', 'dispose']) {
      for (final mode in StreamRecovery.values) {
        test('$action / ${mode.name}', () async {
          final failures = <String>[];
          for (final seed in chaosSeeds) {
            final plan =
                ChaosPlan.generate(FaultProfile.repeatedReconnects, seed);
            final point = SplitMix64(deriveSeed(seed, 77)).nextIntInRange(1, 6);
            var statesAtInterrupt = -1;
            var connectionsAtInterrupt = -1;
            final run = await runChaos(
              plan,
              mode,
              maxRetries: plan.retryBudget,
              interruptAfterStates: point,
              interrupt: (run, cancel, client) {
                statesAtInterrupt = run.states.length;
                connectionsAtInterrupt = run.transport.connections.length;
                if (action == 'cancel') {
                  cancel();
                } else {
                  client.dispose().ignore();
                }
              },
            );
            final problems = <String>[
              if (run.time.uncaughtErrors.isNotEmpty)
                'uncaught errors: ${run.time.uncaughtErrors}',
              if (run.transport.aliveSubscriptionCount != 0)
                'byte subscriptions left alive',
              if (run.time.pendingTimerCount != 0)
                '${run.time.pendingTimerCount} timers left pending',
              if (!run.transport.connections.every((c) => c.isAbortSignalled))
                'a connection was never told to abort',
              if (statesAtInterrupt >= 0 &&
                  run.transport.connections.length != connectionsAtInterrupt)
                'opened a connection after $action',
              if (statesAtInterrupt >= 0 &&
                  run.states.length != statesAtInterrupt)
                'emitted ${run.states.length - statesAtInterrupt} states '
                    'after $action',
            ];
            if (problems.isNotEmpty) {
              failures.add('${_reproduce(plan, mode)} $action after state '
                  '$point\n  - ${problems.join('\n  - ')}');
            }
          }
          expect(failures, isEmpty, reason: failures.take(5).join('\n'));
        });
      }
    }
  });

  test(
      'regression: a drop that arrives while the caller cancels does not '
      'escape to the zone (seed 49, cancel after state 2)', () async {
    final plan = ChaosPlan.generate(FaultProfile.repeatedReconnects, 49);
    final run = await runChaos(
      plan,
      StreamRecovery.none,
      maxRetries: plan.retryBudget,
      interruptAfterStates: 2,
      interrupt: (run, cancel, client) => cancel(),
    );
    // The scenario must really put the drop inside the cancel.
    expect(run.transport.connections.single.isClosedByServer, isTrue);
    expect(run.time.uncaughtErrors, isEmpty);
  });
}
