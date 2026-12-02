## Unreleased

Fixed:

- **A malformed event no longer disappears silently.** An SSE event whose data
  starts with `{` but is not valid JSON (for example two events with no blank
  line between them, or a line cut by a stray carriage return) used to be
  skipped by the Claude and OpenAI adapters, or shown as raw JSON in the answer
  by `CustomRagAdapter`, and the stream could still end as completed. It now
  fails the stream with `ProtocolParseStreamFailure`, keeping everything
  received before it. The default retry policy does not retry it.

- **A bug in caller-supplied code no longer ends the stream silently.** If a
  custom `RetryPolicy` or transport threw something other than an
  `AiStreamFailure`, the state stream closed after its last state as if
  nothing had happened, and the error reached only the zone. The error is now
  added to the state stream, so an `await for` loop rethrows it.

- **A stray carriage return no longer loses an event.** In a stream that uses
  line feeds, a lone carriage return near the start of a `data:` line split
  the line into unknown fields, which the SSE parser ignored, so the event
  vanished and the stream could still end as completed. Streams that mix lone
  CR with LF line endings are now rejected with `ProtocolParseStreamFailure`.
  Found by the bad-network test harness.

- **Cancelling no longer leaks an error to the app.** If the connection
  failed while a caller was cancelling a stream, the failure escaped as an
  uncaught error in the app's zone. Errors that arrive after the caller has
  cancelled are now discarded. Found by the bad-network test harness.

Behaviour change:

- A stream that mixes lone CR line endings with LF or CRLF endings now fails
  as malformed. Streams that consistently use LF, CRLF or CR are unaffected.
- A plain-text custom backend whose chunk starts with `{` but is not valid
  JSON now fails as malformed instead of showing the chunk as text. Send text
  that can contain JSON inside a JSON envelope (`{"text": "..."}`).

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
