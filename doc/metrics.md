# Stream metrics

`ResilientAiStreamClient` can report how each stream went through one
optional callback. It is off by default and adds no dependency.

```dart
final client = ResilientAiStreamClient(
  adapter: const ClaudeSseAdapter(),
  recovery: StreamRecovery.restart,
  onMetrics: (m) => log(
    'outcome=${m.outcome.name} retries=${m.retryCount} '
    'ttft=${m.timeToFirstToken} worstGap=${m.maxTokenGap} '
    'outputTokens=${m.usage?.outputTokens}',
  ),
);
```

`onMetrics` is called exactly once per `stream()` call, when it ends, before
the state stream closes. That includes a stream the caller cancels. If the
callback throws, the error goes to the current zone and the stream is not
affected.

## What is measured

| Field | Meaning |
| --- | --- |
| `outcome` | `completed`, `failed`, `cancelled`, or `errored` (an error from caller-supplied code was delivered on the stream) |
| `failure` | The terminal `AiStreamFailure` when `outcome` is `failed`; `MaxRetriesExceededFailure` when retries ran out |
| `retriedFailures`, `retryCount` | The failure behind each reconnect, in order, and how many there were |
| `timeToFirstToken` | From the start of the stream to the first text delta |
| `meanTokenGap`, `maxTokenGap` | Average and longest time between consecutive text deltas |
| `totalDuration` | From the start of the stream to its end, including waits before reconnecting |
| `textDeltaCount` | Text delta events applied, across all attempts |
| `bytesReceived`, `bytesAfterReconnect` | Response bytes received in total, and after the first reconnect |
| `framesAppliedAfterReconnect` | Events applied after the first reconnect: the progress recovery made |
| `replayedFramesSkipped` | Events a resuming backend sent again and that were skipped (`resume` only) |
| `usage` | Token usage exactly as the provider reported it, or `null` |

Definitions that matter when reading the numbers:

- **A "token" is one text delta event, not a model token.** Providers often
  put several model tokens in one delta. For model token counts, read `usage`.
- **The stream starts when it is listened to**, because `stream()` is lazy.
- **Times are taken when an event is applied, before update coalescing,** so
  they describe the network and the provider, not your UI's frame rate.
- **Gaps that span a reconnect count.** A two-second gap while reconnecting is
  a two-second wait the user saw.
- **With `restart`, counts and times cover every attempt,** including text a
  restart later discarded.
- **`usage` is passed through untouched.** The package never estimates cost
  and ships no price table.
- **Time comes from a `Stopwatch` per stream,** or from `metricsClock` if you
  inject one, for example to make durations deterministic in tests.

## How the numbers are verified

Every metric is checked against the faults the bad-network harness actually
injected, not against what the engine believes happened:

- **From the fault plan:** the outcome and failure type, the number of
  reconnects, the failure behind each one, in order, the number of text deltas
  applied, replayed events skipped, and events applied after a reconnect. The
  harness's oracle derives each from the injected faults and the bytes the
  server sent.
- **From the fake transport's delivery log:** byte counts, and time to first
  token, the mean and worst gap, and total duration. The transport stamps every
  chunk with the fake time it was delivered, so each timing is checked to the
  microsecond.

This runs for every fault profile and recovery mode, on 1,000 seeds each in
CI, as well as when retries run out and when the caller cancels mid-stream.
A separate test runs the repeated-reconnect plans with metrics off and on,
in every recovery mode, and requires an identical sequence of states at
identical times. See
`test/chaos_metrics_test.dart`.

## What it costs

Measured with `benchmark/metrics_overhead.dart`: 2,000 text deltas streamed
through a real client (parser, adapter, reducer, default coalescing) from
memory, 300 runs per configuration, alternating off and on, medians. Apple M3,
macOS 26.6, Dart 3.14.0:

| Build | Metrics off | Metrics on | Difference |
| --- | --- | --- | --- |
| AOT (`dart compile exe`), 3 runs | 2,998–3,066 ns per token | 3,036–3,094 ns per token | 0.9–1.3% (28–38 ns per token) |
| JIT (`dart run`), 2 runs | 3,257–3,300 ns per token | 3,316–3,364 ns per token | 1.8–1.9% (59–64 ns per token) |

What these numbers do and do not show:

- **Roughly 30–60 ns per token, about 1–2%,** on this machine. At the dozens of
  tokens per second a provider streams, that is microseconds per second.
- **They were measured on a laptop, not a phone.** Expect larger absolute
  numbers on a mobile CPU; we have not measured one.
- **Allocation was not measured.** The no-allocation-per-token property rests
  on the code: with metrics on, each text delta reads the clock and updates
  integer fields. With metrics off, the recorder is never created and the byte
  stream is not wrapped; each event costs one null check. Measuring
  allocations would need `package:vm_service`, which would be a dependency.
- **The engine already allocates on every token** (a new snapshot, a new state
  and a longer answer string), so the base cost per token is about 3 µs here.
  The metrics overhead is small relative to that, not zero.

Run the benchmark on your own target before relying on these numbers.
