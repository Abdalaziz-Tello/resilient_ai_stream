# Case study: the stray carriage return

*How a seeded bad-network harness found an answer that completed with a word
missing, in a parser that was following the specification.*

## The bug in one example

A Claude-format stream sends three pieces of text: `Hello `, `world `,
`again`. The second event carries one stray carriage return (`\r`) a few
characters into its `data:` line:

```text
id: 2
event: content_block_delta
dat\ra: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"world "}}
```

What `resilient_ai_stream` 2.0.0, the published version, reported:

| Where the stray CR sits | Final state | `finishReason` | Answer text |
| --- | --- | --- | --- |
| after `d` | `AiStreamCompleted` | `end_turn` | `Hello again` |
| after `da` | `AiStreamCompleted` | `end_turn` | `Hello again` |
| after `dat` | `AiStreamCompleted` | `end_turn` | `Hello again` |
| after `data` | `AiStreamCompleted` | `end_turn` | `Hello again` |
| after `data:` | `AiStreamCompleted` | `end_turn` | `Hello again` |
| after `data: ` | `AiStreamCompleted` | `end_turn` | `Hello again` |

An entire event, `world `, was gone. The stream still reported a normal,
successful completion. No error, no warning, no failure state: an app would
show a fluent-looking answer with a hole in it and every reason to trust it.

Version 2.1.0 reports the same six streams as `AiStreamFailed` with a
`ProtocolParseStreamFailure`, keeping `Hello `, the text that arrived intact.
(These results come from running the same reproduction against the published
2.0.0 commit and against the fix.)

## Why the parser did this

The parser was not careless. It followed the SSE specification, and that is
the uncomfortable part.

The specification accepts three line endings: CRLF, a lone LF, and a lone CR.
So a stray CR is not an invalid byte; it ends the line. `dat\ra: {...}`
becomes two lines, `dat` and `a: {...}`. Neither is a field the specification
knows, and unknown fields must be ignored. The event is left with no data, and
an event with no data is never dispatched. The other positions fail the same
way: after `data`, the remainder starts with `:` and becomes a comment; after
`data:` or `data: `, the event gets empty data and the JSON becomes an
unknown field.

Every step was correct by the specification. The sum was silent data loss.

## How it was found

The package's claim is resilience on bad networks, so we built a test harness
to turn that claim into evidence. A fake server emits a numbered sequence of
tokens. A fault profile disturbs the stream, chosen by a seed: byte splits at
arbitrary points, drops, early closes, long gaps, repeated reconnects, and
malformed SSE. An independent oracle, which knows only what the server put on
the wire, predicts the exact answer a correct client must end up with. Every
run must match it token for token.

The malformed-SSE profile corrupts one event per run: a missing blank line, a
misspelled `id` field, or a stray carriage return at a random position in the
`data:` line.

At 60 seeds, the profile passed. At 1,000 seeds per recovery mode, 29 runs
failed in each mode, about 3% of the profile's runs. The oracle reported
"completed, expected a protocol failure", and a second check, that no
intermediate state ever shows a lost or reordered token, flagged the same runs
as soon as the gap appeared.

Sorting the 1,000 runs by corruption made the pattern exact:

| Corruption | Runs | Outcome on the fixed adapters, before the parser fix |
| --- | --- | --- |
| Stray CR inside the JSON | 326 | All failed visibly |
| Missing blank line | 331 | All failed visibly |
| Misspelled `id` field | 314 | All correct |
| **Stray CR in the first six characters of the `data:` line** | **29** | **All 29 lost their event and completed** |

(The first two rows were already caught by an earlier fix in the same release,
which makes an event that starts with `{` but is not valid JSON fail visibly.
In 2.0.0 those were lost silently too.)

Two things made this findable. The harness checks the exact output, not "an
error was handled"; and it is seeded, so the 29 failures were not flaky, each
one reproduced from its seed on every run. Sixty seeds were not enough to hit
a six-character window often; a thousand were.

## What it meant for 2.0.0

Anyone on 2.0.0 whose server, or a proxy in between, ever emitted a stray
carriage return near the start of a `data:` line would have received an answer
with that event missing and a completed stream. The same was true, in 2.0.0,
for an event whose JSON was malformed, for example two events run together by
a missing blank line: the Claude and OpenAI adapters skipped it, and
`CustomRagAdapter` showed it as raw JSON.

How often this happens in practice is unknown. It needs a server or proxy that
corrupts the stream; we know of no AI provider that emits mixed line endings.
The 3% is the share of harness runs that *always* inject a corruption, not a
share of real streams. The point is not the frequency but the failure mode: when
it happens, nothing reveals it.

## The fix, and why it deviates from the specification

A stray CR and an intended CR are the same byte. No parser can both follow
the specification and keep that event, so 2.1.0 makes a deliberate choice: a
stream may use LF, CRLF or CR line endings, but a stream that mixes a lone CR
with LF-based endings is rejected as malformed, with everything before it kept.
That is a [known deviation from the SSE specification](limitations.md), chosen
because silent loss of answer text is the failure this package exists to
prevent. A CR at the very end of the stream is not judged, since a connection
cut between the CR and LF of a CRLF is an interruption, not corruption.

We considered a narrower rule that accepts mixed endings and rejects only a
lone CR surrounded by invalid fields. It would still have missed the split
after `data`, where the remainder is a legal comment, and it deviates from the
specification as well.

## What we took from it

- **Spec-conformant is not the same as safe.** A parser can follow the
  specification line by line and still lose data silently.
- **Assert the output, not the handling.** "An error was handled" would never
  have flagged a stream that completed normally.
- **Seed everything, and run enough seeds.** A six-character window in a
  hundred-character line is rare per run and certain across a thousand.
