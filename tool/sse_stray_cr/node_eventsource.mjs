// Node's built-in EventSource (undici, a WHATWG implementation).
const port = process.argv[2];
for (const n of [0, 1, 2, 3, 4, 5, 6]) {
  const got = await new Promise((resolve) => {
    const seen = [];
    const es = new EventSource(`http://127.0.0.1:${port}/split/${n}`);
    es.onmessage = (e) => { if (e.data === 'END') { es.close(); resolve(seen); } else seen.push(e.data); };
    setTimeout(() => { es.close(); resolve(seen); }, 3000);
  });
  console.log(`node EventSource  split=${n}  ${JSON.stringify(got)}`);
}
