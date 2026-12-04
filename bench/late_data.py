"""Late-data drill: a gateway loses its backhaul, buffers, then uploads everything at once.

1. Injects BACKHAUL_LOSS (the simulator picks a data concentrator and says which).
2. While it is offline, its transformer's minutes are emitted on time with readings missing.
3. When it comes back, Flink receives minutes-old readings, re-fires the affected windows
   (coalesced, one correction per burst) and ClickHouse keeps the highest revision.
4. Checks that every affected minute ends up with exactly 12 readings per meter.

    python3 bench/late_data.py
"""
from __future__ import annotations

import json
import time

from tarang import ch, inject, results_path


def dt_minutes(dt: str, lo: int, hi: int) -> list[dict]:
    return ch("""
        SELECT toUnixTimestamp64Milli(window_start) AS ts, argMax(meter_readings, revision) AS readings,
               max(revision) AS max_rev, count() AS versions
        FROM tarang.transformer_1m WHERE transformer_id = {dt:String}
          AND window_start >= fromUnixTimestamp64Milli({lo:Int64}) AND window_start < fromUnixTimestamp64Milli({hi:Int64})
        GROUP BY window_start ORDER BY window_start""", dt=dt, lo=lo, hi=hi)


def main() -> dict:
    t0 = int(time.time() * 1000)
    inject("BACKHAUL_LOSS")
    label = None
    for _ in range(30):
        rows = ch("""SELECT entity_id, toUnixTimestamp64Milli(start_time) AS s, toUnixTimestamp64Milli(end_time) AS e
                     FROM tarang.labels WHERE fault = 'BACKHAUL_LOSS' AND start_time >= fromUnixTimestamp64Milli({t:Int64}) - INTERVAL 2 SECOND
                     ORDER BY start_time LIMIT 1""", t=t0)
        if rows:
            label = rows[0]
            break
        time.sleep(2)
    if not label:
        raise SystemExit("no BACKHAUL_LOSS label appeared")
    dt = "DT-" + label["entity_id"][4:]
    meters = ch("SELECT count() AS n FROM tarang.assets FINAL WHERE kind = 'METER' AND transformer_id = {dt:String}", dt=dt)[0]["n"]
    expected = 12 * meters
    lo = label["s"] // 60000 * 60000
    hi = (label["e"] // 60000 + 1) * 60000
    print(f"{label['entity_id']} offline {(label['e'] - label['s']) / 60000:.1f} min; transformer {dt}, {meters} meters, "
          f"expect {expected} readings/minute")

    # While offline: wait until the first affected minute has been emitted on time.
    time.sleep(max(0, (lo + 60_000 + 20_000 - time.time() * 1000) / 1000))
    during = dt_minutes(dt, lo, hi)
    during_at = int(time.time() * 1000) - 20_000  # minutes closed (and published) by now
    print("while offline:", [(r["readings"], r["max_rev"]) for r in during])

    # After it reconnects: wait for the burst, the 2 s coalescing timer and ClickHouse's flush.
    time.sleep(max(0, (label["e"] + 75_000 - time.time() * 1000) / 1000))
    after = dt_minutes(dt, lo, hi)
    burst = ch("""SELECT max(revision) AS r FROM tarang.transformer_1m WHERE transformer_id = {dt:String}
                  AND window_start >= fromUnixTimestamp64Milli({lo:Int64})""", dt=dt, lo=lo)
    # Every minute that ended while the gateway was offline. A minute with no readings at all
    # does not exist until the upload arrives, so count from the clock, not from the rows.
    by_ts = {r["ts"]: r for r in after}
    affected = list(range(lo, label["e"] // 60000 * 60000, 60000))
    complete = [by_ts.get(t, {"ts": t, "readings": 0, "max_rev": None, "versions": 0}) for t in affected]
    print("after upload:", [(r["readings"], r["max_rev"]) for r in after])
    res = {
        "gateway": label["entity_id"], "transformer": dt, "meters": meters,
        "offline_minutes": round((label["e"] - label["s"]) / 60000, 1),
        "affected_minutes": len(complete),
        "readings_missing_while_offline": sum(max(0, expected - {r["ts"]: r for r in during}.get(t, {"readings": 0})["readings"])
                                              for t in affected if t + 60_000 <= during_at),
        "minutes_exact_after_upload": sum(1 for r in complete if r["readings"] == expected),
        "max_revision": burst[0]["r"] if burst else 0,
        "versions_per_minute_max": max((r["versions"] for r in after), default=0),
        "too_late_readings": ch("SELECT count() AS n FROM tarang.late_readings WHERE transformer_id = {dt:String}", dt=dt)[0]["n"],
    }
    res["ok"] = res["affected_minutes"] > 0 and res["minutes_exact_after_upload"] == res["affected_minutes"]
    return res


if __name__ == "__main__":
    r = main()
    print(json.dumps(r, indent=1))
    results_path().mkdir(parents=True, exist_ok=True)
    (results_path() / "late_data.json").write_text(json.dumps(r, indent=1))
