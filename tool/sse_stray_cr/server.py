# Serves three SSE events, LF line endings, with one stray CR inserted in the
# second event's data line after a given prefix. GET /split/<n> (n = prefix length,
# 0 = no stray CR at all, as a control).
import http.server, socketserver, sys
LINE = "data: world "
def body(n):
    second = LINE if n == 0 else LINE[:n] + "\r" + LINE[n:]
    return ("data: Hello \n\n" + second + "\n\n" + "data: again\n\n" + "data: END\n\n").encode()
PAGE = """<!doctype html><meta charset=utf-8><title>SSE stray CR</title><pre id=out>running</pre><script>
(async () => {
  const lines = [navigator.userAgent];
  for (const n of [0,1,2,3,4,5,6]) {
    const got = await new Promise((resolve) => {
      const seen = []; const es = new EventSource('/split/' + n);
      es.onmessage = (e) => { if (e.data === 'END') { es.close(); resolve(seen); } else seen.push(e.data); };
      setTimeout(() => { es.close(); resolve(seen); }, 3000);
    });
    lines.push('browser EventSource split=' + n + '  ' + JSON.stringify(got));
  }
  const nl = String.fromCharCode(10);
  document.getElementById('out').textContent = lines.join(nl) + nl + 'DONE';
})();
</script>"""
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/page":
            page = PAGE.encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(page)))
            self.end_headers()
            self.wfile.write(page)
            return
        n = int(self.path.rsplit("/", 1)[1])
        b = body(n)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)
    def log_message(self, *a): pass
socketserver.TCPServer.allow_reuse_address = True
with socketserver.ThreadingTCPServer(("127.0.0.1", int(sys.argv[1])), H) as s:
    s.serve_forever()
