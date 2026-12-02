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
          int? bytesAtCancel;
          final run = await runChaos(plan, mode,
              maxRetries: plan.retryBudget,
              isMeasured: true,
              interruptAfterStates: point, interrupt: (run, cancel, client) {
            cancelledAt = run.time.elapsed;
            // Bytes the transport adds after this point race the cancel on
            // its way down and are never received; they don't count.
            bytesAtCancel = run.transport.connections
                .fold<int>(0, (sum, c) => sum + c.bytesDelivered);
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
            // Ground truth: every reconnect that started opened a
            // connection; one cancelled during its backoff did not.
            final started = run.transport.connections.length - 1;
            if (m.retryCount != started) {
              problems.add('retryCount ${m.retryCount}, $started reconnects '
                  'opened (${reconnects.length} announced)');
            }
            final delivered = bytesAtCancel ??
                run.transport.connections
                    .fold<int>(0, (sum, c) => sum + c.bytesDelivered);
            if (m.bytesReceived != delivered) {
              problems.add('bytesReceived ${m.bytesReceived}, delivered '
                  '$delivered');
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

  group('turning metrics on does not change what the stream emits', () {
    for (final profile in FaultProfile.values) {
      test(profile.name, () async {
        final failures = <String>[];
        for (final seed in _seeds) {
          for (final mode in StreamRecovery.values) {
            final plan = ChaosPlan.generate(profile, seed);
            final off =
                await runChaos(plan, mode, maxRetries: plan.retryBudget);
            final on = await runChaos(plan, mode,
                maxRetries: plan.retryBudget, isMeasured: true);
            if (_trace(on).join('\n') != _trace(off).join('\n') ||
                off.metrics.isNotEmpty) {
              failures.add(_describe(plan, mode));
            }
          }
        }
        expect(failures, isEmpty, reason: failures.take(5).join('\n'));
      });
    }
  });

  group('delivery and outcomes on every path', () {
    test('delivered after the state stream has closed', () async {
      for (final wire in [_completedWire, _droppedWire]) {
        final order = <String>[];
        final client = _client(wire, onMetrics: (m) => order.add('metrics'));
        await client
            .stream(_request)
            .forEach((s) => order.add('state'))
            .then((_) => order.add('done'));
        await Future<void>.delayed(Duration.zero);
        await client.dispose();
        expect(order.last, 'metrics');
        expect(order.where((e) => e == 'metrics'), hasLength(1));
        expect(order.indexOf('done'), order.length - 2);
      }
    });

    test('a throwing onMetrics fires after the stream closed normally',
        () async {
      final events = <String>[];
      await runZonedGuarded(() async {
        final client = _client(_completedWire,
            onMetrics: (_) => throw StateError('broken metrics sink'));
        final states = await client.stream(_request).toList();
        events.add('stream closed: ${states.last.runtimeType}');
        await Future<void>.delayed(Duration.zero);
        await client.dispose();
      }, (e, _) => events.add('zone error: ${e.runtimeType}'));
      expect(events, [
        'stream closed: AiStreamCompleted',
        'zone error: StateError',
      ]);
    });

    test('completion on end of stream (allowCompletionOnEof) is completed',
        () async {
      final metrics = <AiStreamMetrics>[];
      final client = _client(
          'data: {"type":"content_block_delta","index":0,'
          '"delta":{"type":"text_delta","text":"hi"}}\n\n',
          onMetrics: metrics.add,
          allowCompletionOnEof: true);
      await client.stream(_request).drain<void>();
      await Future<void>.delayed(Duration.zero);
      await client.dispose();
      expect(metrics.single.outcome, AiStreamOutcome.completed);
      expect(metrics.single.textDeltaCount, 1);
    });

    test('stream() on an already-disposed client is failed', () async {
      final metrics = <AiStreamMetrics>[];
      final client = _client(_completedWire, onMetrics: metrics.add);
      await client.dispose();
      final states = await client.stream(_request).toList();
      await Future<void>.delayed(Duration.zero);
      expect(states.last, isA<AiStreamFailed>());
      expect(metrics.single.outcome, AiStreamOutcome.failed);
      expect(metrics.single.failure, isA<ProtocolParseStreamFailure>());
    });

    test('an error from caller code is errored', () async {
      final metrics = <AiStreamMetrics>[];
      final client = ResilientAiStreamClient(
        adapter: const ClaudeSseAdapter(),
        recovery: StreamRecovery.restart,
        retryPolicy: const _ThrowingRetryPolicy(),
        uiCoalesceInterval: Duration.zero,
        onMetrics: metrics.add,
        transport: CustomCallbackTransport(
            onOpenStream: (_) async => Stream.value(utf8.encode(_droppedWire))),
      );
      final errors = <Object>[];
      await client.stream(_request).handleError(errors.add).drain<void>();
      await Future<void>.delayed(Duration.zero);
      await client.dispose();
      expect(errors.single, isA<StateError>());
      expect(metrics.single.outcome, AiStreamOutcome.errored);
      expect(metrics.single.failure, isNull);
    });

    test('disposing mid-stream is cancelled, delivered once', () async {
      final metrics = <AiStreamMetrics>[];
      final bytes = StreamController<List<int>>();
      final client = ResilientAiStreamClient(
        adapter: const ClaudeSseAdapter(),
        uiCoalesceInterval: Duration.zero,
        onMetrics: metrics.add,
        transport:
            CustomCallbackTransport(onOpenStream: (_) async => bytes.stream),
      );
      final firstText = Completer<void>();
      var isDone = false;
      client.stream(_request).listen((s) {
        if (s is AiStreamStreaming && !firstText.isCompleted) {
          firstText.complete();
        }
      }, onDone: () => isDone = true);
      bytes.add(utf8
          .encode(_completedWire.split('data: {"type":"message_stop"').first));
      await firstText.future;
      await client.dispose();
      await Future<void>.delayed(const Duration(milliseconds: 10));
      expect(isDone, isTrue);
      expect(metrics.single.outcome, AiStreamOutcome.cancelled);
      expect(metrics.single.textDeltaCount, 1);
      await bytes.close();
    });

    test('a stream that is never listened to is never measured', () async {
      final metrics = <AiStreamMetrics>[];
      final client = _client(_completedWire, onMetrics: metrics.add);
      client.stream(_request);
      await Future<void>.delayed(const Duration(milliseconds: 10));
      await client.dispose();
      expect(metrics, isEmpty);
    });

    test('a reconnect cancelled during its backoff is not counted', () async {
      final metrics = <AiStreamMetrics>[];
      var opens = 0;
      final client = ResilientAiStreamClient(
        adapter: const ClaudeSseAdapter(),
        recovery: StreamRecovery.restart,
        retryPolicy:
            const ExponentialBackoffPolicy(initialDelay: Duration(seconds: 5)),
        uiCoalesceInterval: Duration.zero,
        onMetrics: metrics.add,
        transport: CustomCallbackTransport(onOpenStream: (_) async {
          opens++;
          return Stream.value(utf8.encode(_droppedWire));
        }),
      );
      late final StreamSubscription<AiStreamState> subscription;
      final reconnecting = Completer<void>();
      subscription = client.stream(_request).listen((s) {
        if (s is AiStreamReconnecting && !reconnecting.isCompleted) {
          reconnecting.complete();
        }
      });
      await reconnecting.future;
      await subscription.cancel();
      await Future<void>.delayed(const Duration(milliseconds: 10));
      await client.dispose();
      expect(opens, 1);
      expect(metrics.single.outcome, AiStreamOutcome.cancelled);
      expect(metrics.single.retryCount, 0);
    });
  });
}

final _request = AiStreamRequest(url: Uri.parse('https://x.example'));

const _completedWire = 'data: {"type":"content_block_delta","index":0,'
    '"delta":{"type":"text_delta","text":"hi"}}\n\n'
    'data: {"type":"message_stop"}\n\n';

/// Text, then the connection ends without a completion event.
const _droppedWire = 'data: {"type":"content_block_delta","index":0,'
    '"delta":{"type":"text_delta","text":"hi"}}\n\n';

ResilientAiStreamClient _client(
  String wire, {
  required void Function(AiStreamMetrics) onMetrics,
  bool allowCompletionOnEof = false,
}) =>
    ResilientAiStreamClient(
      adapter: const ClaudeSseAdapter(),
      uiCoalesceInterval: Duration.zero,
      allowCompletionOnEof: allowCompletionOnEof,
      onMetrics: onMetrics,
      transport: CustomCallbackTransport(
          onOpenStream: (_) async => Stream.value(utf8.encode(wire))),
    );

final class _ThrowingRetryPolicy implements RetryPolicy {
  const _ThrowingRetryPolicy();
  @override
  int get maxRetries => 1;
  @override
  bool shouldRetry(AiStreamFailure failure, int attempt) =>
      throw StateError('bug in a custom retry policy');
  @override
  Duration delayForAttempt(int attempt) => Duration.zero;
}

/// Everything observable about a run's states, at the time each arrived.
List<String> _trace(ChaosRun run) => [
      for (var i = 0; i < run.states.length; i++)
        [
          run.stateTimes[i],
          run.states[i].runtimeType,
          jsonEncode(run.states[i].snapshot.text),
          jsonEncode(run.states[i].snapshot.thinkingText),
          run.states[i].snapshot.messageId,
          run.states[i].snapshot.lastEventId,
          run.states[i].snapshot.finishReason,
          run.states[i].snapshot.usage,
          switch (run.states[i]) {
            AiStreamFailed(:final failure) =>
              '${failure.runtimeType}: ${failure.message}',
            AiStreamReconnecting(:final attempt, :final nextRetryDelay) =>
              'attempt $attempt after $nextRetryDelay',
            AiStreamSearchingKnowledgeBase(:final statusMessage) =>
              statusMessage,
            AiStreamConnecting() ||
            AiStreamThinking() ||
            AiStreamStreaming() ||
            AiStreamCompleted() =>
              '',
          },
        ].join(' | '),
    ];
