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
  final client = ResilientAiStreamClient(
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

  test('real socket: cancelling mid-stream makes the client close it',
      () async {
    // The server stalls for 5 s halfway through, so a socket closed within
    // 1 s of the cancel can only have been closed by the client.
    final plan = ChaosPlan.custom(
        tokenCount: 20, faults: const [StallPastIdleTimeout(AnyByte(500))]);
    final server = await SocketChaosServer.start(plan,
        stallDuration: const Duration(seconds: 5),
        slowOpenDelay: _beyondTimeout);
    final client = ResilientAiStreamClient(
        adapter: const ClaudeSseAdapter(), uiCoalesceInterval: Duration.zero);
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
    expect(DateTime.now().difference(cancelledAt),
        lessThan(const Duration(seconds: 1)));
    expect(server.connections, hasLength(1), reason: 'no reconnect');
    await client.dispose();
    await server.close();
  });
}
