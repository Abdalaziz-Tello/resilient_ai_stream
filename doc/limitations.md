# Limitations and deliberate deviations

This page lists where the package deliberately departs from a specification,
what it cannot detect, and behaviour that might surprise you. Each entry says
why.

## Known deviation from the SSE specification

### Mixed line endings are rejected

**What the specification says.** An SSE stream may end lines with CRLF, a
lone LF, or a lone CR, and nothing forbids mixing them within one stream.

**What this package does.** It accepts a stream that uses LF, CRLF or CR. It
rejects a stream that mixes a lone CR with LF-based endings, failing it with
`ProtocolParseStreamFailure` and keeping everything received before.
A CR that is the very last character of the stream is not judged, because a
connection cut between the CR and the LF of a CRLF is an interruption, not
corruption.

**Why.** In a stream that otherwise uses LF, a stray carriage return is still,
by the specification, a line ending. If it lands inside or just after the
`data` field name, a conforming parser turns the line into fields it must
ignore, or into empty data, and the event is dropped. The stream then
completes normally with part of the answer missing and no error anywhere.
Version 2.0.0 parsed exactly like this. The bad-network test harness showed
that every such stray CR lost its event; see
[the stray carriage return case study](case-study-stray-carriage-return.md).

A stray CR and an intended one are the same byte, so no parser can both
follow the specification and keep that event. Silent loss of answer text is
the failure this package exists to prevent, so we chose to deviate.

**Who is affected.** Only a server that deliberately mixes a lone CR with LF
or CRLF line endings. We know of no AI provider that does. If your own
server mixes line endings on purpose, normalise them to LF in a custom
`AiStreamTransport` before the bytes reach the parser.

**Implemented in** `Utf8SseTransformer`
(`lib/src/core/parser/utf8_sse_transformer.dart`).

## Deliberate behaviour

### An event that starts with `{` but is not valid JSON fails the stream

All four adapters treat an event whose data starts with `{` as a JSON object.
If it does not decode, the stream fails with `ProtocolParseStreamFailure`
instead of skipping the event or showing it as text.

A consequence for plain-text custom backends: a text chunk that starts with
`{` but is not valid JSON now fails as malformed. Send text that can contain
JSON inside a JSON envelope, such as `{"text": "..."}`.

**Implemented in** `rejectMalformedJsonObject`
(`lib/src/infrastructure/adapters/malformed_json_event.dart`).

### A plain-text chunk that is itself valid JSON is not shown

`CustomRagAdapter` reads any JSON object as an envelope and looks for its
known fields. A plain-text chunk such as `{"a": 1}` or `[1, 2]` is therefore
read as an envelope with no text, and nothing is shown. Use a JSON envelope
for answers that can contain JSON.

## What no SSE client can detect

Some corruption leaves a stream that is valid SSE with a different meaning.
No client can tell it from what the server meant to send:

- **A misspelled `data` field name** (for example `dta: {...}`). By the
  specification the line is an unknown field and is ignored, so the event has
  no data and is never dispatched.
- **A valid but wrong event,** such as a text delta with the wrong text.

The Claude and OpenAI Chat streaming formats carry no sequence number, so a
missing event cannot be noticed from the events that remain.
