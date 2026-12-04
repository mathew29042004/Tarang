"""Exactly-once check from the outside.

Every meter reports every 5 s, so a complete transformer-minute holds exactly
12 readings per meter. Summed over the state, a closed minute must contain
12 x (number of meters) readings: fewer means loss, more means duplicates got
through. Substation outages legitimately remove readings, so drills run with
fault injection off, or pass --exclude-outages.

    python3 bench/completeness.py --minutes 30
"""
from __future__ import annotations

import argparse
import json

from tarang import ch, results_path


def meters() -> int:
    return ch("SELECT count() AS n FROM tarang.assets FINAL WHERE kind = 'METER'")[0]["n"]


def minutes_between(from_ms: int, to_ms: int, exclude_outages: bool = True) -> list[dict]:
    expected = 12 * meters()
    outage = """AND substation_id NOT IN (
        SELECT entity_id FROM tarang.labels WHERE fault = 'SUBSTATION_OUTAGE'
        AND start_time < fromUnixTimestamp64Milli({to:Int64}) AND end_time > fromUnixTimestamp64Milli({from:Int64}) - INTERVAL 1 MINUTE)""" if exclude_outages else ""
    rows = ch(f"""
        SELECT toUnixTimestamp64Milli(window_start) AS ts, sum(meter_readings) AS readings, max(revision) AS max_revision,
               uniqExact(substation_id) AS subs
        FROM tarang.transformer_1m FINAL
        WHERE window_start >= fromUnixTimestamp64Milli({{from:Int64}}) AND window_start < fromUnixTimestamp64Milli({{to:Int64}}) {outage}
        GROUP BY window_start ORDER BY window_start""", **{"from": from_ms, "to": to_ms})
    if exclude_outages:
        # Expected readings only for the substations still included.
        per_sub = {r["substation_id"]: r["n"] for r in ch(
            "SELECT substation_id, 12 * count() AS n FROM tarang.assets FINAL WHERE kind = 'METER' GROUP BY substation_id")}
        excluded = {r["entity_id"] for r in ch("""
            SELECT entity_id FROM tarang.labels WHERE fault = 'SUBSTATION_OUTAGE'
            AND start_time < fromUnixTimestamp64Milli({to:Int64}) AND end_time > fromUnixTimestamp64Milli({from:Int64}) - INTERVAL 1 MINUTE""",
                                                  **{"from": from_ms, "to": to_ms})}
        expected = sum(v for k, v in per_sub.items() if k not in excluded)
    for r in rows:
        r["expected"] = expected
        r["ratio"] = r["readings"] / expected if expected else 0
    return rows


def summarize(rows: list[dict]) -> dict:
    if not rows:
        return {"minutes": 0}
    return {
        "minutes": len(rows),
        "readings": sum(r["readings"] for r in rows),
        "expected": sum(r["expected"] for r in rows),
        "missing": sum(max(0, r["expected"] - r["readings"]) for r in rows),
        "extra": sum(max(0, r["readings"] - r["expected"]) for r in rows),
        "worst_ratio_low": min(r["ratio"] for r in rows),
        "worst_ratio_high": max(r["ratio"] for r in rows),
        "corrected_minutes": sum(1 for r in rows if r["max_revision"] > 0),
    }


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=int, default=30)
    ap.add_argument("--settle", type=int, default=3, help="ignore the most recent N minutes (still open or correcting)")
    a = ap.parse_args()
    import time
    now = int(time.time() * 1000) // 60000 * 60000
    rows = minutes_between(now - (a.minutes + a.settle) * 60000, now - a.settle * 60000)
    for r in rows:
        flag = "" if r["readings"] == r["expected"] else ("  <- missing" if r["readings"] < r["expected"] else "  <- EXTRA")
        print(f"{time.strftime('%H:%M', time.localtime(r['ts'] / 1000))}  {r['readings']:>8} / {r['expected']:<8} "
              f"rev {r['max_revision']}{flag}")
    s = summarize(rows)
    print(json.dumps(s, indent=1))
    results_path().mkdir(parents=True, exist_ok=True)
    (results_path() / "completeness.json").write_text(json.dumps(s, indent=1))
