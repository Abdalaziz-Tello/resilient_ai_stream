import sys, requests, httpx, sseclient, httpx_sse
port = sys.argv[1]
for n in range(7):
    url = f"http://127.0.0.1:{port}/split/{n}"
    a = [e.data for e in sseclient.SSEClient(requests.get(url, stream=True)).events() if e.data != "END"]
    with httpx.Client() as c, httpx_sse.connect_sse(c, "GET", url) as src:
        b = [e.data for e in src.iter_sse() if e.data != "END"]
    print(f"sseclient-py      split={n}  {a}")
    print(f"httpx-sse         split={n}  {b}")
