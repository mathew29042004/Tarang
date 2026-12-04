"""Community check-in pipeline: latency, correctness on live infrastructure, throughput.

    API_BENCH=1 docker compose up -d --no-deps api   # accept synthetic bench:N stations
    python3 bench/community.py

Path measured: POST /api/public-chargers/checkin → community.checkins.v1 → Flink trust filter →
station health → community.station_status.v1 → API relay → SSE in the client.

Uses only synthetic "bench:N" stations (1 km apart on a line east of Chennai), never real ones,
and deletes every bench row from ClickHouse at the end. Flink keeps small per-key state for the
bench keys until its TTL expires; the API and UI filter them out.
"""
import json
import statistics
import threading
import time
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

from tarang import ch, ch_exec, results_path

API = "http://localhost:8080"
RUN = uuid.uuid4().hex[:6]


def post(station: str, status: str, client: str, wait: int = 0) -> int:
    body = json.dumps({"station_id": station, "status": status, "wait_min": wait}).encode()
    req = urllib.request.Request(f"{API}/api/public-chargers/checkin", data=body, method="POST",
                                 headers={"Content-Type": "application/json", "User-Agent": f"bench-{RUN}-{client}"})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code


class SSE(threading.Thread):
    """Collects 'station' and 'charger_alert' events with the time they arrived."""

    def __init__(self):
        super().__init__(daemon=True)
        self.station: dict[str, list[float]] = {}
        self.alerts: list[dict] = []
        self.ready = threading.Event()

    def run(self):
        with urllib.request.urlopen(f"{API}/api/stream", timeout=600) as r:
            event = None
            self.ready.set()
            for raw in r:
                line = raw.decode().rstrip("\n")
                if line.startswith("event: "):
                    event = line[7:]
                elif line.startswith("data: ") and event in ("station", "charger_alert"):
                    d = json.loads(line[6:])
                    if event == "station":
                        self.station.setdefault(d["station_id"], []).append(time.time())
                    else:
                        self.alerts.append(d)


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(p / 100 * (len(xs) - 1))))]


def latency(sse: SSE, n: int) -> dict:
    sent = {}
    for i in range(n):
        st = f"bench:{100 + i}"
        sent[st] = time.time()
        assert post(st, "working", f"lat{i}") == 200
        time.sleep(0.05)
    deadline = time.time() + 30
    while time.time() < deadline and sum(1 for s in sent if s in sse.station) < n:
        time.sleep(0.2)
    lat = [(sse.station[s][0] - t) * 1000 for s, t in sent.items() if s in sse.station]
    return {"sent": n, "received": len(lat), "p50_ms": round(pct(lat, 50)), "p95_ms": round(pct(lat, 95)),
            "p99_ms": round(pct(lat, 99)), "max_ms": round(max(lat))}


def trust() -> dict:
    # Impossible travel: bench:0 then bench:500 (500 km away) a second later.
    post("bench:0", "working", "travel")
    time.sleep(1)
    post("bench:500", "working", "travel")
    # Burst: eight stations 1 km apart within ~8 s from one client (limit: 6 per 10 min).
    for i in range(8):
        post(f"bench:{600 + i}", "working", "burst")
        time.sleep(1)
    time.sleep(6)
    rows = ch(f"""SELECT reason, count() AS n FROM tarang.checkins_rejected
                  WHERE station_id LIKE 'bench:%' AND ts > now() - INTERVAL 10 MINUTE GROUP BY reason""")
    got = {r["reason"]: int(r["n"]) for r in rows}
    return {"impossible_travel_rejected": got.get("impossible_travel", 0), "expected_travel": 1,
            "burst_rejected": got.get("burst", 0), "expected_burst": 2}


def outage(sse: SSE) -> dict:
    st = "bench:900"
    t0 = time.time()
    post(st, "broken", "o1")
    post(st, "broken", "o2")
    while time.time() - t0 < 20 and not any(a["station_id"] == st and a["type"] == "PUBLIC_CHARGER_DOWN" for a in sse.alerts):
        time.sleep(0.1)
    down_ms = (time.time() - t0) * 1000
    time.sleep(2)
    post(st, "working", "o3")
    t1 = time.time()
    while time.time() - t1 < 20 and not any(a["station_id"] == st and a["type"] == "PUBLIC_CHARGER_RECOVERED" for a in sse.alerts):
        time.sleep(0.1)
    types = [a["type"] for a in sse.alerts if a["station_id"] == st]
    return {"alerts": types, "down_alert_after_second_report_ms": round(down_ms),
            "recovered_alert_ms": round((time.time() - t1) * 1000)}


def throughput(n: int, workers: int) -> dict:
    t0 = time.time()
    with ThreadPoolExecutor(workers) as ex:
        codes = list(ex.map(lambda i: post(f"bench:{2000 + i}", "working", f"tp{i}"), range(n)))
    dt = time.time() - t0
    ok = codes.count(200)
    # Wait for Flink's output to cover every accepted check-in.
    deadline = time.time() + 60
    done = 0
    while time.time() < deadline:
        done = int(ch(f"SELECT count() AS n FROM tarang.station_status FINAL WHERE station_id LIKE 'bench:%' "
                      f"AND toInt32(substring(station_id, 7)) BETWEEN 2000 AND {2000 + n - 1}")[0]["n"])
        if done >= ok:
            break
        time.sleep(0.5)
    return {"posted": n, "accepted": ok, "workers": workers, "seconds": round(dt, 2),
            "accepted_per_s": round(ok / dt), "statuses_in_clickhouse": done,
            "drain_s": round(time.time() - t0 - dt, 1)}


def cleanup():
    for t, col in [("charger_checkins", "station_id"), ("station_status", "station_id"),
                   ("station_status_log", "station_id"), ("community_alerts", "station_id"),
                   ("checkins_rejected", "station_id")]:
        ch_exec(f"ALTER TABLE tarang.{t} DELETE WHERE {col} LIKE 'bench:%' SETTINGS mutations_sync = 1")


def main():
    sse = SSE()
    sse.start()
    sse.ready.wait(10)
    time.sleep(1)
    r = {"latency_sse": latency(sse, 200)}
    print("latency", r["latency_sse"])
    r["trust_filter"] = trust()
    print("trust", r["trust_filter"])
    r["outage"] = outage(sse)
    print("outage", r["outage"])
    r["throughput"] = throughput(2000, 32)
    print("throughput", r["throughput"])
    srv = ch("""SELECT quantile(0.5)(dateDiff('millisecond', checkin_time, kafka_time)) AS p50,
                       quantile(0.99)(dateDiff('millisecond', checkin_time, kafka_time)) AS p99, count() AS n
                FROM tarang.station_status_log WHERE station_id LIKE 'bench:%'""")[0]
    r["server_side_api_to_status_topic"] = {"p50_ms": float(srv["p50"]), "p99_ms": float(srv["p99"]), "n": int(srv["n"])}
    print("server side", r["server_side_api_to_status_topic"])
    cleanup()
    r["measured_at"] = time.strftime("%Y-%m-%d %H:%M IST")
    (results_path() / "community.json").write_text(json.dumps(r, indent=1))
    return r


if __name__ == "__main__":
    main()
