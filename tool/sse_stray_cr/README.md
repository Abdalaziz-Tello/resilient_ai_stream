# Stray carriage return: cross-client reproduction

A local server sends four SSE events with LF line endings:
`Hello `, `world `, `again`, `END`. In `/split/N` the second event's data line
`data: world ` carries one stray carriage return after its first N characters
(`N = 0` sends it intact, as a control). Every client below prints the `data`
of each message it received, apart from `END`.

```sh
python3 server.py 8765 &                                   # the server
node --experimental-eventsource node_eventsource.mjs 8765  # Node's EventSource (undici)

python3 -m venv venv && venv/bin/pip install requests sseclient-py httpx httpx-sse
venv/bin/python python_clients.py 8765                     # sseclient-py, httpx-sse

# A real browser: open http://127.0.0.1:8765/page, or headless:
"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" --headless=new \
  --virtual-time-budget=60000 --dump-dom http://127.0.0.1:8765/page
```

Results on 2 December 2026:

| N (stray CR after) | Chrome 158 (headless) | Node 22.21 `EventSource` | sseclient-py 2.1.0 | httpx-sse 0.4.3 |
| --- | --- | --- | --- | --- |
| 0 (no stray CR) | `Hello `, `world `, `again` | same | same | same |
| 1 (`d`) | `Hello `, `again` | same | same | same |
| 2 (`da`) | `Hello `, `again` | same | same | same |
| 3 (`dat`) | `Hello `, `again` | same | same | same |
| 4 (`data`) | `Hello `, `""`, `again` | same | same | same |
| 5 (`data:`) | `Hello `, `""`, `again` | same | same | same |
| 6 (`data: `) | `Hello `, `""`, `again` | same | same | same |

Not part of the published package.
