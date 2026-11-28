"""scripts/smoke_client.py: drive a running Statloom API with the standard library only.

Used by scripts/smoke.sh. Waits for /readyz, registers a connection, metric, and engine, submits one
job with an idempotency key, replays it, and prints the job id (the last line of stdout). Exits non-zero
with a message on the first unexpected answer. Contains no real credentials: the connection points at an
address that is never connected to (the API only validates its config).
"""
import json
import sys
import time
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"


def call(method, path, body=None, headers=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE + path, data=data, method=method,
                                 headers={"content-type": "application/json", **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return r.status, {k.lower(): v for k, v in r.headers.items()}, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in e.headers.items()}, json.loads(e.read() or b"{}")


def need(cond, message):
    if not cond:
        sys.exit(f"smoke check failed: {message}")


deadline = time.monotonic() + 120
while True:
    try:
        status, _, _ = call("GET", "/readyz")
        if status == 200:
            break
    except OSError:
        pass
    need(time.monotonic() < deadline, "the API did not become ready within 120 seconds")
    time.sleep(1)

if "--ready-only" in sys.argv:
    sys.exit(0)

s, _, conn = call("POST", "/v1/connections", {"name": "smoke-c", "type": "postgres", "secret": "pw",
                                              "config": {"host": "203.0.113.1", "port": 1, "database": "d", "user": "u"}})
need(s == 201 and "secret" not in json.dumps(conn), f"connection registration answered {s}")
s, _, metric = call("POST", "/v1/metrics", {"name": "smoke-m"})
need(s == 201, f"metric creation answered {s}")
s, _, mv = call("POST", f"/v1/metrics/{metric['id']}/versions",
                {"sql_template": "SELECT variant, value FROM t WHERE d = :d", "metric_type": "continuous",
                 "parameters": [{"name": "d", "type": "date"}]})
need(s == 201, f"metric version answered {s}")
s, _, engine = call("POST", "/v1/engines", {"name": "smoke-e"})
need(s == 201, f"engine creation answered {s}")
s, _, ev = call("POST", f"/v1/engines/{engine['id']}/versions", {"engine_name": "reference"})
need(s == 201, f"engine version answered {s}")

job = {"metric_version_id": mv["id"], "engine_version_id": ev["id"], "connection_id": conn["id"],
       "parameters": {"d": "2024-01-01"}, "engine_params": {}, "control_variant": "control"}
s, h, first = call("POST", "/v1/jobs", job, {"Idempotency-Key": "smoke-key-1"})
need(s == 202 and first["status"] == "queued", f"job submit answered {s}")
s, h, again = call("POST", "/v1/jobs", job, {"Idempotency-Key": "smoke-key-1"})
need(s == 202 and h.get("idempotent-replayed") == "true" and again["id"] == first["id"], "replay was not recognised")
print(first["id"])
