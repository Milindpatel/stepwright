"""Start one order over HTTP and wait for it to finish. Needs only the standard library."""

import json
import sys
import time
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000"
ORDER = {"customer": "ada@example.com", "items": [{"sku": "lamp", "quantity": 1, "price": 80}]}


def call(path: str, body: dict | None = None) -> dict:
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(BASE + path, data, {"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=5) as response:
        return json.load(response)


deadline = time.monotonic() + 60
while True:
    try:
        call("/healthz")
        break
    except OSError:
        if time.monotonic() > deadline:
            raise
        time.sleep(1)

run = call("/api/runs", {"workflow": "order_fulfilment", "input": ORDER})
while run["status"] == "running" and time.monotonic() < deadline:
    time.sleep(0.5)
    run = call(f"/api/runs/{run['id']}")
print(run["id"], run["status"], run["result"] or run["error"])
sys.exit(run["status"] != "completed")
