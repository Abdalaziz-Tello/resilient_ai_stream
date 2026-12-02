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

`onMetrics` is called exactly once for every stream that is listened to,
after the stream has ended and its state stream has closed. That includes a
stream the caller cancels and a client disposed mid-stream. A stream that is
never listened to never starts, so it is not measured.

If the callback throws, the stream has already closed and is not affected.
The error is reported to the current zone as an uncaught error. In a Flutter
app that reaches your global error handler; in a plain Dart program with no
error handler it ends the program, as any uncaught error does.

**Outcomes:**

- `completed`: the provider's completion event arrived, or, with
  `allowCompletionOnEof: true`, the response ended.
- `failed`: the stream ended in `AiStreamFailed`, including calling
  `stream()` on a client that was already disposed.
- `cancelled`: the caller cancelled, or the client was disposed while the
  stream was running.
- `errored`: an error from caller-supplied code, such as a throwing
  `RetryPolicy`, was delivered on the state stream.

`AiStreamOutcome` may gain values in a minor release, so a `switch` on it
should have a `default` branch. Every `AiStreamMetrics` constructor parameter
except `outcome` is optional, so fields can be added without breaking code
that builds one in tests.

## What is measured

| Field | Meaning |
| --- | --- |
| `outcome` | `completed`, `failed`, `cancelled`, or `errored` (an error from caller-supplied code was delivered on the stream) |
| `failure` | The terminal `AiStreamFailure` when `outcome` is `failed`; `MaxRetriesExceededFailure` when retries ran out |
| `retriedFailures`, `retryCount` | The failure behind each reconnect, in order, and how many there were. A reconnect counts once its new connection is requested; one cancelled during the backoff does not |
| `timeToFirstToken` | From the start of the stream to the first text delta |
| `meanTokenGap`, `maxTokenGap` | Average and longest time between consecutive text deltas |
| `totalDuration` | From the start of the stream to its end, including waits before reconnecting |
| `textDeltaCount` | Text delta events applied, across all attempts |
| `bytesReceived`, `bytesAfterReconnect` | Response bytes received in total, and after the first reconnect |
| `framesAppliedAfterReconnect` | Events applied after the first reconnect: the progress recovery made |
| `replayedFramesSkipped` | Events skipped because an event with the same ID had already been applied: in practice, events a resuming backend sent again (`resume` only) |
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

The bad-network harness checks the metrics against what it actually injected,
not against what the engine believes happened. Each check below runs on 1,000
seeds per fault profile and recovery mode in CI (60 when run locally by
default). Where a value can only be compared with the engine's own output,
that is said too.

**Simulated tier** (fake transport, fake time; `test/chaos_metrics_test.dart`):

- **From the oracle,** which derives everything from the injected faults and
  the bytes the server sent:
  - the outcome and failure type;
  - the number of reconnects and the failure behind each one, in order;
  - text deltas applied;
  - replayed events skipped;
  - events applied after a reconnect.
- **From the fake transport's delivery log,** which stamps every chunk with
  the fake time it was delivered: bytes received, time to first token, and
  the mean and worst gap, each to the microsecond. For completed streams,
  `totalDuration` equals the delivery time of the last byte.
- **Compared with the engine's own output:** for failed streams,
  `totalDuration` is compared with the time the terminal state reached the
  listener, because the failure happens at a timeout or backoff decision
  inside the client that the transport cannot see. `usage` is compared with
  the snapshot's; for completed streams it is also checked against the
  values the server sent.
- **When retries run out:** the same checks, plus `retryCount` equals the
  retry budget.
- **When the caller cancels mid-stream:**
  - the outcome is `cancelled`;
  - `totalDuration` ends at the cancel;
  - `retryCount` equals the reconnects that actually opened a connection;
  - bytes equal those delivered before the cancel.

  Text deltas and timings are not checked for cancelled runs.
- **Metrics off versus on:** every profile, mode and seed runs twice, and the
  full sequence of states must be identical, with the same text, IDs, finish
  reason, usage and failures at the same times.
- **Specific paths, one test each:**
  - completion at end of stream (`allowCompletionOnEof`);
  - a client that was already disposed;
  - `errored`;
  - dispose mid-stream;
  - a stream that is never listened to;
  - a reconnect cancelled during its backoff;
  - delivery after the stream has closed;
  - a throwing callback.

**Real-socket tier** (`test/chaos_tier_b_test.dart`, 50 seeds in CI):

- The same oracle-derived counts are checked: outcome, reconnects and their
  causes, text deltas, replays skipped, events after a reconnect, and usage
  on completion.
- Bytes must equal what the server wrote, except for a rejected (malformed)
  stream, which must have read no more than that.
- Timings are not checked here, because this tier runs in real time.

## What it costs

Measured with `benchmark/metrics_overhead.dart`: 2,000 text deltas streamed
through a real client (parser, adapter, reducer, default coalescing) from
memory, 300 runs per configuration, alternating off and on, medians. Apple M3,
macOS 26.6, Dart 3.14.0:

| Build | Metrics off | Metrics on | Difference |
| --- | --- | --- | --- |
| AOT (`dart compile exe`), 5 runs | 2,918–3,066 ns per token | 2,958–3,094 ns per token | 0.9–1.4% (28–42 ns per token) |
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
