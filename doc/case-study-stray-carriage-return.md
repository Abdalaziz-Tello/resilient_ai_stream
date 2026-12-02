# The stray carriage return: an event every conformant SSE client loses

*One stray `\r` in a Server-Sent Events stream makes an event disappear, and
the SSE specification requires it. Every client we tested, in three languages
and one browser, does exactly what the specification says: it drops the event,
or delivers it empty, and reports nothing. A seeded test harness found the
case; this is what it is, how far it reaches, and why `resilient_ai_stream`
now refuses such a stream instead of swallowing it.*

## The case in one stream

A server sends three messages with ordinary LF line endings: `Hello `,
`world `, `again`. In the second one, a single carriage return has crept into
the `data:` line, three characters in:

```text
data: Hello ⏎
⏎
dat\ra: world ⏎
⏎
data: again ⏎
⏎
```

What the client delivers to the application depends on where the stray CR
lands. Results from Chrome 158 (`EventSource`), Node 22.21 (`EventSource`),
and the Python clients sseclient-py 2.1.0 and httpx-sse 0.4.3, all identical:

| Stray CR after | Messages delivered | `world ` |
| --- | --- | --- |
| *(no stray CR)* | `Hello `, `world `, `again` | delivered |
| `d`, `da` or `dat` | `Hello `, `again` | **the event is gone** |
| `data`, `data:` or `data: ` | `Hello `, `""`, `again` | **the event arrives with empty data** |

No error event fires, no exception is raised, and the connection stays
healthy. The stream simply continues with one message missing or blank.

**The careful practice is what hides the damage.** When the event is dropped,
nothing reaches the application at all. When it arrives empty, one trace
remains: an application that parses every message as JSON fails on `""`, and
that failure is visible. But skipping empty messages is an ordinary defensive
guard in SSE consumers, and an application that writes it turns that visible
failure into a silent loss. Whether the text is dropped or emptied, the
careful client ends up showing the user an answer with a hole in it and no
sign of trouble. `resilient_ai_stream` 2.0.0 was one of them: its adapters
skipped events with empty data.

## Why every conformant client does this

The WHATWG HTML Living Standard, section "Parsing an event stream", allows
three line endings, `end-of-line = ( cr lf / cr / lf )`: CRLF, a lone LF, or a
lone CR. A carriage return on its own is therefore not an invalid byte. It
ends the line, exactly as the specification intends, and nothing in the
specification forbids mixing line endings within one stream.

The section "Interpreting an event stream" then decides the rest:

- **`dat` ⏎ `a: world `**: two lines. `dat` has no colon, so the whole line is
  a field name with an empty value. `a` is the field name of the second line.
  Neither is `event`, `data`, `id` or `retry`, so for both "the field is
  ignored". The event ends with an empty data buffer, and the dispatch steps
  say: "If the data buffer is an empty string, set the data buffer and the
  event type buffer to the empty string and return." No event is dispatched.
- **`data` ⏎ `: world `**: `data` is a valid field with an empty value, which
  adds a line feed to the data buffer, so the buffer is no longer empty and an
  event is dispatched with empty data. `: world ` starts with a colon, which
  makes it a comment, and comments are ignored.
- **`data:` or `data: ` ⏎ `world `**: the same empty `data` field, then a line
  whose field name (`world `) is unknown and ignored.

The specification has no notion of a malformed event body. The `error` event
covers connection failures only. So a conformant client has nothing to report.
It also has no way to know: a stray CR and an intended CR are the same byte.

## How far the claim reaches

**Verified, by running the same stream** (reproduction in
`tool/sse_stray_cr/`):

- Chrome 158, headless (Blink's `EventSource`)
- Node.js 22.21, built-in `EventSource` (undici)
- Python: sseclient-py 2.1.0 and httpx-sse 0.4.3
- Dart: `resilient_ai_stream` 2.0.0

**Follows from the specification, but not run by us:** Firefox, Safari, and
SSE clients in Go, Java, Kotlin, Swift, Rust or other languages, and other
Dart clients. A client that follows the specification behaves as above by
definition. A client that does **not** treat a lone CR as a line ending, for
example one that splits lines only on LF, behaves differently, by reasoning
rather than by test: when the CR lands after the colon it becomes part of the
value, so `world ` arrives with a stray `\r` in front of it. When it lands
inside the field name (`dat\ra: ...`), the field is still unknown and the
event is still lost. We did not find such a client among those we tested, and
we have not surveyed for them.

**Unknown:** how often real servers or proxies emit a stray carriage return.
We know of no AI provider that mixes line endings. The case needs a server or
something in between to corrupt the stream.

**Not claimed:** that an application never notices. With an empty-data event,
an application that parses every message as JSON fails on `""`, which is
visible. Only one that skips empty messages loses the text silently, and that
guard is common, which is the point above. When the event is dropped
entirely, there is nothing for the application to notice at all.

## How we found it

`resilient_ai_stream` turns AI provider streams (Claude, OpenAI, custom RAG
backends) into UI states for Dart and Flutter apps, aimed at users on weak
networks. To back that claim with evidence, we built a seeded test harness. A
fake server emits a numbered token sequence, a fault profile disturbs the
stream, and an independent oracle, which knows only what the server put on the
wire, predicts the exact answer a correct client must end up with. Every run
must match it token for token, and any failing run reproduces from its seed.

One profile corrupts a single event per run: a missing blank line, a
misspelled `id` field, or a stray carriage return at a random position in the
`data:` line. At 60 seeds it passed. At 1,000 seeds per recovery mode, 29 runs
failed in each mode, about 3% of the profile's runs. In every one of them the
stream reported a normal completion with one token missing. Sorted by
corruption, the pattern was exact: all 29 were a stray CR in the first six
characters of a `data:` line, and every such run lost its event. A stray CR
inside the JSON payload broke the JSON, which an earlier fix already made the
client reject, and those 326 runs failed visibly.

The 3% is the share of runs that always inject a corruption, not a share of
real streams. Sixty seeds rarely hit a six-character window; a thousand always
did.

## What it meant for `resilient_ai_stream` 2.0.0

Version 2.0.0 parsed SSE exactly as the specification says. For a Claude
stream, the client applied `Hello ` and `again`, skipped the empty event (an
empty event carries no text for an AI stream), and ended in
`AiStreamCompleted` with finish reason `end_turn` and the text `Hello again`.
An app would have shown a fluent answer with a word missing and every reason
to trust it. Version 2.0.0 also skipped, or showed as raw JSON, an event whose
JSON was malformed.

## What 2.1.0 does instead: refuse, visibly

Since no parser can both conform and keep the event, `resilient_ai_stream`
2.1.0 makes a deliberate choice and documents it as a
[known deviation from the SSE specification](limitations.md). A stream may use
LF, CRLF or CR line endings, but one that mixes a lone CR with LF-based endings
is rejected. The client ends in `AiStreamFailed` with a
`ProtocolParseStreamFailure` and keeps everything that arrived intact (here,
`Hello `). A CR that is the very last byte of the stream is not judged,
because a connection cut between the CR and LF of a CRLF is an interruption,
not corruption.

The trade-off is explicit. A server that deliberately mixes line endings,
which the specification allows, is now rejected. We know of no AI provider
that does, and a server that does can normalise its line endings, or a custom
transport can do it before the parser. A narrower rule that tolerates mixing
and rejects only a lone CR between invalid fields would still miss the
`data` ⏎ `: world ` split, where the remainder is a legal comment, and would
deviate from the specification as well.

## What to take from it

- **"Spec-conformant" is not the same as "lossless".** Every client here is
  correct, and the text is still gone.
- **If you consume SSE, do not silently skip an unexpectedly empty message.**
  The defensive guard that skips empty data is what turns this corruption from
  a visible failure into a silent one. Here an empty message is the only trace
  a lost message leaves, so treat it as a symptom, not as noise.
- **Assert the output, not the handling.** A test that checks "an error was
  handled" would never flag a stream that completed normally.
- **Seed everything, and run enough seeds.** A six-character window in a
  hundred-character line is rare per run and certain across a thousand.
