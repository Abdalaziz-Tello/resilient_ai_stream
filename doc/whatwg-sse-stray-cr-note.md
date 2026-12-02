<!--
Draft of an issue for https://github.com/whatwg/html/issues, kept here so the
record and its reproduction stay together. Written as a question, not a
change request. Expected outcome: closed as working as intended, which is
fine; the value is a public record with a runnable reproduction.
-->

**Title:** Server-sent events: is it intended that a stray CR in a `data:` line drops or empties the event silently?

This is a question about one kind of corrupted stream, not a proposal to
change the parsing rules.

**Stream** (LF line endings, with one stray CR in the second event):

```
data: Hello \n
\n
dat\ra: world \n
\n
data: again \n
\n
```

**What happens:** the `message` events are `Hello ` and `again`. The second
event is not dispatched, and no `error` event fires.

Per "Interpreting an event stream", a lone CR is a line ending
(`end-of-line = ( cr lf / cr / lf )`), so the line becomes `dat` and
`a: world `. Both are unknown fields and are ignored, the data buffer stays
empty, and dispatch returns without firing.

With the CR just after `data`, `data:` or `data: `, the event *is* dispatched,
but its `data` is the empty string, and the text is ignored as a comment or as
an unknown field.

**Observed identically on 2 December 2026** in Chrome 158 (headless), the
`EventSource` built into Node.js 22.21, and the Python libraries sseclient-py
2.1.0 and httpx-sse 0.4.3. A self-contained reproduction, a small server plus
these clients, is at
<https://github.com/Abdalaziz-Tello/resilient_ai_stream/tree/cfbedf80038d070214dd4155973369b87d9fe415/tool/sse_stray_cr>.

**Why it may be worth knowing:** a page cannot tell a stray CR from an
intended one, and the parsing rules define no error for a malformed body, so
the loss is invisible to it. In the empty-data case, a page that follows the
common defensive practice of skipping empty messages turns the one visible
trace into a silent loss.

**The questions:**

1. Is this outcome intended, given that mixing line endings within one stream
   is allowed?
2. If so, would a short non-normative note for implementers or authors be
   useful? For example, that a stray CR in a field line can drop an event or
   empty its data without any error.

For context only: in one Dart client we chose to reject streams that mix a
lone CR with LF line endings, as a documented deviation from the
specification. We mention it as a single data point, not as a suggestion.
