## 2.2.0

New:

- **Stream metrics, opt-in.** `ResilientAiStreamClient(onMetrics: ...)` is
  called once for every stream that is listened to, after it has closed,
  with `AiStreamMetrics`:
  - the outcome and the typed failure;
  - the failure behind each reconnect;
  - time to first token, and the mean and worst gap between text deltas;
  - total duration;
  - bytes and events recovered after a reconnect;
  - the provider's token usage, passed through untouched.

  Off by default; with it off, no recorder is created and the byte stream is
  not wrapped. `metricsClock` makes durations deterministic in tests.
  Overhead measured at about 1–2% per token on a laptop, not yet on a phone.
  The bad-network harness checks the counts against the injected faults, and
  the timings against the fake transport's delivery log; `doc/metrics.md`
  lists exactly what is checked and what is only compared with the engine's
  own output.
- `AiStreamMetrics`, `AiStreamOutcome` and `AiStreamMetricsClock` are
  exported. Only `outcome` is required when constructing `AiStreamMetrics`,
  so later fields will not break code that builds one. `AiStreamOutcome` may
  gain values in a minor release.

Documentation:

- The README publishes the bad-network results: each fault profile, what is
  injected, which recovery modes and seed counts it runs with on a simulated
  transport and on a real socket, what "held" means, and what is not proven.
- The stray carriage return case study is reframed as what it is: a property
  of the SSE protocol that every conformant client shares, verified in
  Chrome, Node and two Python clients. It also explains why skipping empty
  messages hides the loss.

## 2.1.0

**Upgrade if you use 2.0.0. Version 2.0.0 could silently drop part of an
answer and still report the stream as completed** when the server, or a
proxy in between, sent malformed SSE. The stream ended in
`AiStreamCompleted` with a normal finish reason, and nothing showed that text
was missing. 2.1.0 reports these streams as `AiStreamFailed` with a
`ProtocolParseStreamFailure` and keeps everything received before the
corruption. See `doc/case-study-stray-carriage-return.md`.

Migrating from 2.0.0:

Three inputs that 2.0.0 accepted silently now stop the stream with an
`AiStreamFailed` state (`ProtocolParseStreamFailure`). Check these before
upgrading:

- **Your backend mixes line endings.** If it ends some lines with a lone CR
  and others with LF or CRLF, every stream that mixes them now fails where
  2.0.0 silently continued. Make the backend use one convention, or normalise
  line endings to LF in a custom `AiStreamTransport`.
- **Your plain-text backend sends a chunk that starts with `{` but is not
  valid JSON.** 2.0.0 showed it as text; 2.1.0 fails the stream. Send such
  text inside a JSON envelope (`{"text": "..."}`).
- **Your backend sends an event whose JSON is malformed.** 2.0.0 skipped it,
  or showed raw JSON; 2.1.0 fails the stream, keeping the text received
  before it.

One more change in error delivery: if your own `RetryPolicy` or transport
throws something other than an `AiStreamFailure`, that error now arrives on
the state stream (an `await for` loop rethrows it) instead of only in the
zone.

Fixed:

- **A stray carriage return could drop a whole event.** In a stream that uses
  line feeds, a lone CR in the first characters of a `data:` line made that
  event disappear while the stream completed normally. Found by the new
  bad-network test harness (29 of 1,000 seeded malformed-SSE runs). Fixed by
  rejecting mixed line endings, which is a deliberate deviation from the SSE
  specification; see below.
- **A malformed JSON event was skipped or shown as raw text.** An event whose
  data starts with `{` but is not valid JSON (for example two events with no
  blank line between them) was skipped by the Claude and OpenAI adapters, or
  shown as raw JSON in the answer by `CustomRagAdapter`. It now fails the
  stream visibly. The default retry policy does not retry it.
- **A bug in caller-supplied code ended the stream silently.** If a custom
  `RetryPolicy` or transport threw something other than an `AiStreamFailure`,
  the state stream closed after its last state as if the answer had simply
  stopped. The error is now added to the state stream, so an `await for` loop
  rethrows it.
- **Cancelling could leak an error to the app.** If the connection failed
  while a caller was cancelling, the failure reached the app's zone as an
  uncaught error. Errors that arrive after the caller has cancelled are now
  discarded.

Known deviation from the SSE specification:

- **Mixed line endings are rejected.** The specification allows a stream to
  mix CR, LF and CRLF line endings. 2.1.0 accepts each on its own, but fails a
  stream that mixes a lone CR with LF-based endings. A stray CR and an
  intended one are the same byte, so following the specification is exactly
  what dropped the event above. We know of no AI provider that mixes line
  endings. See `doc/limitations.md`.

Behaviour changes:

- A stream that mixes lone CR line endings with LF or CRLF endings now fails
  as malformed. Streams that consistently use LF, CRLF or CR are unaffected.
- A plain-text custom backend whose chunk starts with `{` but is not valid
  JSON now fails as malformed instead of showing the chunk as text. Send text
  that can contain JSON inside a JSON envelope (`{"text": "..."}`).
- A non-`AiStreamFailure` error from a custom `RetryPolicy` or transport is
  now delivered on the state stream instead of only to the zone.

Documentation and tests:

- `doc/recovery-semantics.md` states, per provider and recovery mode, what
  "recovery" means: resuming the same generation versus keeping and reporting
  what arrived.
- `doc/limitations.md` lists deliberate deviations and what no SSE client can
  detect.
- A seeded bad-network harness now runs in CI: a fake transport in fake time
  (1,000 seeds per fault profile and recovery mode) and a real loopback socket
  (50 seeds), each checked token for token against an independent oracle.

## 2.0.0

New:

- **Web transport.** `DefaultHttpStreamTransport` now works in browsers via
  `fetch` + `ReadableStream` (only `dart:js_interop`, still zero dependencies),
  with abort on cancel, HTTP status/body failures, back-pressure, CORS notes and
  optional `includeCredentials`. Selected automatically by conditional export.
- **OpenAI.** `OpenAiSseAdapter` now assembles streamed `tool_calls` (parallel
  calls supported), reads usage (`stream_options.include_usage`), finish reasons,
  refusals and in-band errors, and can select a choice via `choiceIndex`. New
  `OpenAiResponsesSseAdapter` covers the Responses API (text, reasoning, function
  calls, citations, usage, completed/incomplete/failed). New
  `CompositeAiAdapter.universal()` routes every built-in protocol.
- **Usage and finish reason.** `AiStreamSnapshot.usage` (`AiStreamUsage`) and
  `finishReason`, populated for Claude, OpenAI Chat and Responses.
- **`IncrementalJsonHealer`.** Scans only newly appended text and caches its
  preview. The client uses it by default (a custom `JsonHealer` still works as
  before). Repair is better: dangling/unfinished keys are dropped, partial
  literals (`tru`) are completed, number suffixes (`1.`, `-`) are trimmed, and
  partial `\uXXXX` escapes are removed.
- **`TimerCoalescer`** replaces the misleadingly named `FrameSyncedCoalescer`
  (kept as a deprecated typedef) and accepts a `frameScheduler`, so Flutter apps
  can truly align updates to frames; `ResilientAiStreamClient(frameScheduler:)`.
- **Localizable status text.** `AiStreamMessages` (`english` default, `arabic`
  preset, or your own) replaces hard-coded Arabic strings.

Fixed:

- A connection that closes in the middle of a multi-byte character (for
  example half of an Arabic letter) is now a `NetworkStreamFailure` instead of
  a `ProtocolParseStreamFailure`, so `restart`/`resume` recovery retries it.
  Invalid UTF-8 *inside* the stream is still a protocol failure. Verified
  against the live Claude API by cutting the stream mid-character.

Breaking changes (hence 2.0.0):

- `AiStreamEvent` gains `MessageMetadataEvent` and `ToolCallsFinishedEvent`;
  exhaustive switches must handle them.
- The default tool-call status text is English; pass `messages:
  AiStreamMessages.arabic` for the old wording. `ClaudeSseAdapter` no longer
  emits a `StatusUpdateEvent` with fixed Arabic text at `tool_use` start.
- `OpenAiSseAdapter` now emits `MessageStartedEvent` for the role chunk, so the
  state becomes `AiStreamThinking` before the first token.
- Healed previews no longer substitute `null` for a key without a value
  (`{"a":` previews as `{}`).
- Earlier unreleased changes: no automatic request replay by default, explicit
  none/restart/resume recovery, EOF without completion is a failure, opt-in
  JSON lines, opening/idle deadlines and per-request cancellation, conditional
  native exports, regression and local HTTP tests, and CI with JS smoke checks.

## 1.0.0

- Initial release of `resilient_ai_stream` built with Dart 3 `sealed class` hierarchies and Clean Architecture.
- Added `AiStreamState`, `AiStreamEvent`, and `AiStreamFailure` sealed hierarchies for exhaustive pattern matching.
- Added `Utf8SseTransformer` for multi-byte UTF-8 safety (prevents Arabic and Emoji corruption across TCP chunk boundaries).
- Added `DefaultPartialJsonHealer` state machine to repair truncated JSON (`input_json_delta` and structured outputs) in real time.
- Added `DefaultHttpStreamTransport` (`dart:io`) and `CustomCallbackTransport` (for `Dio`, `http`, `rhttp`).
- Added `ClaudeSseAdapter`, `CustomRagAdapter`, `CompositeAiAdapter`, and `OpenAiSseAdapter`.
