# Recovery semantics

"Recovers mid-stream" can mean two different things, and they hold under
different conditions. This page states each one separately: what the engine
does, when it holds, and where it is implemented.

- **(a) Resume:** reconnect and continue the *same* generation, so the final
  answer is the one the model was already writing.
- **(b) Preserve and report:** keep every event that fully arrived, report the
  interruption as a typed failure, and never duplicate or corrupt anything,
  including across UTF-8 and SSE chunk boundaries.

## Summary

What each `StreamRecovery` mode gives you, per provider:

| Provider | `none` (default) | `restart` | `resume` |
| --- | --- | --- | --- |
| Anthropic Messages API, called directly | (b) | New generation replaces the partial answer | Not usable: fails on the first event |
| OpenAI Chat Completions, called directly | (b) | New generation replaces the partial answer | Not usable: fails on the first event |
| OpenAI Responses API, called directly | (b) | New generation replaces the partial answer | Not usable: fails on the first event |
| Your own backend that honours the resume contract | (b) | New generation replaces the partial answer | **(a)**, plus (b) for each attempt |

`resume` fails on the first event against these three provider APIs because
their streams carry no SSE `id:` field, and resume requires an explicit,
unique ID on every event. The failure is a `ProtocolParseStreamFailure`, so it
is visible rather than silent.

`restart` is neither (a) nor (b) across a reconnect. It re-sends the request,
which starts a new generation and may be billed again, and it discards the
partial answer from the failed attempt.

## (b) Preserve and report

**What the engine guarantees** in every mode, within one connection attempt:

1. **UTF-8 is decoded incrementally across chunk boundaries.** A multi-byte
   character split across network chunks is reassembled. A connection that
   ends in the middle of a character is reported as `NetworkStreamFailure`
   (an interruption). Invalid bytes inside the stream are reported as
   `ProtocolParseStreamFailure`.
   *Implemented in* `Utf8SseTransformer` (`lib/src/core/parser/utf8_sse_transformer.dart`).
2. **An SSE event is applied only once its terminating blank line has
   arrived.** An event cut off by a drop is discarded whole, never half-applied.
   *Implemented in* `Utf8SseTransformer.bind`.
3. **All the events parsed from one SSE frame are applied together.**
   *Implemented in* the frame loop of `ResilientAiStreamClient.stream`
   (`lib/src/application/resilient_ai_stream_client.dart`).
4. **A stream that ends without the provider's completion event is a failure,
   not a success.** The completion events are Claude `message_stop`, OpenAI
   `[DONE]` and Responses `response.completed`/`response.incomplete`, and
   `done: true` or `is_final: true` for custom backends.
   *Implemented in* `ResilientAiStreamClient.stream`.
5. **A malformed event fails the stream visibly.** It is reported as
   `ProtocolParseStreamFailure`, never skipped silently and never shown as
   answer text. The default retry policy does not retry it. Two rules apply:
   - An event whose data starts with `{` but is not valid JSON, for example
     two events with no blank line between them, is malformed.
     *Implemented in* `rejectMalformedJsonObject`
     (`lib/src/infrastructure/adapters/malformed_json_event.dart`), called by
     all four adapters.
   - A stream may use LF, CRLF or CR line endings, but not a mix. A lone
     carriage return in a stream that uses line feeds is malformed. This is a
     deliberate deviation from the SSE specification; see
     [limitations](limitations.md). Without
     this rule a stray CR inside the `data` field name would split the line
     into unknown fields, and the event would disappear without any error.
     A CR at the very end of the stream is not judged, because a connection
     cut between the CR and LF of a CRLF is an interruption.
     *Implemented in* `Utf8SseTransformer`.
6. **The terminal `AiStreamFailed` state carries the snapshot of everything
   applied before the failure:** text, thinking, tool calls, citations and
   usage. Its `failure` is one of the typed `AiStreamFailure` classes.

**There is no separate "truncated" state.** Two kinds of truncation are
reported differently:

| What happened | State | How to tell |
| --- | --- | --- |
| The connection was interrupted | `AiStreamFailed` | `failure` says why; `snapshot.finishReason` is `null` |
| The provider stopped early, e.g. at a token limit | `AiStreamCompleted` | `snapshot.finishReason` is the provider's value, e.g. `max_tokens` (Claude), `length` (OpenAI Chat) or the incomplete reason (Responses) |

**Conditions and limits:**

- **With `restart`, (b) holds only within one attempt.** After a reconnect the
  previous attempt's partial answer is discarded. While waiting to reconnect,
  `AiStreamReconnecting` still shows it. If every retry fails, `AiStreamFailed`
  holds only the last attempt's partial answer.
- **`allowCompletionOnEof: true` turns point 4 off.** An interrupted stream is
  then reported as completed. Use it only for a backend that signals completion
  by closing the connection.
- **Plain-text custom backends cannot send a chunk that is itself valid JSON.**
  `CustomRagAdapter` reads a JSON object as an envelope, so a plain-text chunk
  such as `{"a": 1}` or `[1, 2]` is treated as an envelope with no text and is
  not shown, and a plain-text chunk that starts with `{` but is not valid JSON
  fails the stream as malformed (point 5). Send text inside a JSON envelope
  (`{"text": "..."}`) if your answers can contain JSON.

## (a) Resume

**What the engine does** with `recovery: StreamRecovery.resume`:

1. On a reconnect it re-sends the same request with a `Last-Event-ID` header
   carrying the ID of the last applied event.
2. It skips any replayed frame whose ID was already applied, as a whole frame.
3. It rejects, as `ProtocolParseStreamFailure`:
   - an application event with no explicit `id:` of its own (an inherited ID
     is not accepted as an identity);
   - a backend that starts a different message (a new generation) instead of
     replaying the old one.
4. It keeps the whole snapshot across the reconnect.

*Implemented in* `ResilientAiStreamClient.stream`: the `Last-Event-ID` header,
the `seenIds` set and the message-ID check.

**What your backend must do:**

- Replay the **same** generation from just after the `Last-Event-ID` it
  receives. In practice this means the backend runs the provider stream to
  completion on its side, stores the events, and serves reconnects from that
  store.
- Put an explicit, unique, non-empty `id:` on every application event.

**Conditions and limits:**

- **Seen IDs are kept in memory for the lifetime of one stream.** This is a
  client for a bounded answer, not for an event feed that never ends.
- **The retry budget counts every reconnect in the stream,** including
  reconnects that came after progress. With `maxRetries: 3`, a fourth drop
  ends the stream with `MaxRetriesExceededFailure`, even if each earlier
  reconnect succeeded. The backoff delay also keeps growing across the stream.
- **A resumed stream stays in `AiStreamReconnecting`** until the first event
  that was not already applied arrives.

## What the providers themselves document

These quotes were checked on **2 December 2026**. Provider documentation
changes, so check the linked pages for the current wording.

**Anthropic Messages API.** The streaming documentation shows events with
`event:` and `data:` lines only, and documents no way to reconnect to an
interrupted stream. Its "Error recovery" section describes sending a **new**
request built from the partial answer:

> Construct a continuation request: Create a new API request that includes
> the partial assistant response as the beginning of a new assistant message.

That wording is for Claude 4.5 and earlier. For Claude 4.6 and later:

> Create a new API request with a user message containing the partial
> response and an instruction to continue.

> Tool use and thinking blocks cannot be partially recovered.

Source: <https://platform.claude.com/docs/en/build-with-claude/streaming>

This is a new generation that is given the partial text, not (a). The engine
does not send continuation requests. An app can build one from
`AiStreamFailed.snapshot.text`.

**OpenAI Responses API, background mode.** OpenAI documents a real resume for
responses created with `background: true` and `stream: true`:

> If the connection drops, resume the stream by passing the last event's
> `sequence_number` as `starting_after`.

The documented example is
`GET https://api.openai.com/v1/responses/resp_123?stream=true&starting_after=42`.

Source: <https://developers.openai.com/api/docs/guides/background>

**This package does not implement that mechanism today.** OpenAI's resume is
a different request (a `GET` to the response's own URL, not a repeat of the
original request), and its cursor is the `sequence_number` inside the JSON
event, not an SSE `id:` or `Last-Event-ID` header. Our `resume` mode expects
the latter, so against the Responses API it fails on the first event, as the
summary table shows.

**OpenAI Chat Completions.** No resume mechanism is documented in the
streaming guide (<https://developers.openai.com/api/docs/guides/streaming-responses>).
