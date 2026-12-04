"""End-to-end smoke test of the running stack:  make smoke   (exit code 1 on any failure)

Calls every API route and checks what a user would notice: status 200, a sane body, data that
is fresh, physically plausible numbers, the Flink job running with recent checkpoints, and a
live server-sent-event stream. Written after the audit that found /api/events.csv had returned
502 since its first commit and a transformer at 41,717% loading (docs/INCIDENTS.md #17, #18).
"""
import json
import socket
import sys
import time
import urllib.request

API = "http://localhost:8080"
FLINK = "http://localhost:8081"
failures = []


def get(path, base=API, timeout=20):
    with urllib.request.urlopen(base + path, timeout=timeout) as r:
        return r.status, r.read()


def check(name, ok, detail=""):
    print(f"  {'ok  ' if ok else 'FAIL'} {name}{'  ' + detail if detail else ''}")
    if not ok:
        failures.append(name)


print("API routes")
routes = ["/healthz", "/api/overview", "/api/pipeline", "/api/substations", "/api/transformers", "/api/gateways",
          "/api/ev", "/api/charging", "/api/forecast", "/api/outages", "/api/events.csv", "/api/charging-deserts",
          "/api/public-chargers", "/api/public-chargers/live", "/api/public-chargers/alerts",
          "/api/public-chargers/h3", "/api/public-chargers/history", "/api/public-chargers/quality",
          "/api/community/pipeline", "/"]
bodies = {}
for p in routes:
    try:
        code, body = get(p)
        bodies[p] = body
        check(p, code == 200, f"{len(body)} bytes")
    except Exception as e:  # noqa: BLE001 - report every failure, keep going
        check(p, False, str(e)[:120])

print("\nData")
try:
    tr = json.loads(bodies["/api/transformers"])
    worst = max((t["loading_pct"] for t in tr), default=0)
    check("transformer loading plausible (< 400%)", 0 < worst < 400, f"max {worst}%")
except Exception as e:  # noqa: BLE001
    check("transformer loading plausible", False, str(e)[:120])
try:
    pc = json.loads(bodies["/api/public-chargers"])
    n = len(pc["stations"])
    check("public chargers loaded", n > 100, f"{n} stations")
    bad = [s["id"] for s in pc["stations"] if not (6 < s["lat"] < 21 and 71 < s["lon"] < 94) or not s["state"]]
    check("every station inside South India with a state", not bad, f"{len(bad)} bad" if bad else "")
except Exception as e:  # noqa: BLE001
    check("public chargers", False, str(e)[:120])
try:
    pl = json.loads(bodies["/api/pipeline"])
    check("pipeline endpoint has content", bool(pl), "")
except Exception as e:  # noqa: BLE001
    check("pipeline", False, str(e)[:120])
try:
    head = bodies["/api/events.csv"].decode().splitlines()[0]
    check("events.csv header", head.startswith("event_id,type,severity"), "")
except Exception as e:  # noqa: BLE001
    check("events.csv", False, str(e)[:120])

print("\nFlink")
try:
    jobs = json.loads(get("/jobs/overview", FLINK)[1])["jobs"]
    running = [j for j in jobs if j["state"] == "RUNNING"]
    check("job running", len(running) == 1, f"{running[0]['tasks']['running']}/{running[0]['tasks']['total']} tasks" if running else "")
    if running:
        cp = json.loads(get(f"/jobs/{running[0]['jid']}/checkpoints", FLINK)[1])
        last = (cp.get("latest") or {}).get("completed")
        age = (time.time() * 1000 - last["latest_ack_timestamp"]) / 1000 if last else 1e9
        check("checkpoint in the last 2 minutes", age < 120, f"{age:.0f} s ago" if last else "none yet")
except Exception as e:  # noqa: BLE001
    check("flink", False, str(e)[:120])

print("\nLive stream")
try:
    s = socket.create_connection(("localhost", 8080), timeout=10)
    s.sendall(b"GET /api/stream HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\n\r\n")
    buf, t0 = b"", time.time()
    while b": connected" not in buf and time.time() - t0 < 10:
        buf += s.recv(4096)
    s.close()
    check("SSE stream opens", b"text/event-stream" in buf and b": connected" in buf, f"{time.time() - t0:.2f} s")
except Exception as e:  # noqa: BLE001
    check("SSE stream opens", False, str(e)[:120])
# Grid events are rare by design (a few per 5 minutes), so freshness is checked where they land.
try:
    import subprocess
    age = subprocess.run(["docker", "compose", "exec", "-T", "clickhouse", "clickhouse-client", "-q",
                          "SELECT dateDiff('second', max(detected_time), now()) FROM tarang.events"],
                         capture_output=True, text=True, timeout=30).stdout.strip()
    check("an anomaly detected in the last 15 minutes", age.isdigit() and int(age) < 900, f"newest {age} s ago")
except Exception as e:  # noqa: BLE001
    check("event freshness", False, str(e)[:120])

print(f"\n{'all checks passed' if not failures else f'{len(failures)} failed: ' + ', '.join(failures)}")
sys.exit(1 if failures else 0)
