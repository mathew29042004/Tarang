"""Chaos drills: break one component at a time and time the system's own recovery.

    python3 bench/chaos.py taskmanager   # kill the Flink TaskManager (state restored from checkpoint)
    python3 bench/chaos.py bridge        # kill the MQTT->Kafka bridge for 30 s
    python3 bench/chaos.py kafka         # restart the Kafka broker
    python3 bench/chaos.py all

For each drill: time until fresh PMU data reaches ClickHouse again, and the
completeness of every minute around the incident (12 readings per meter per
minute: anything missing was lost, anything extra was double-counted).
Run with random fault injection off (TARANG_FAULT_EVERY=0) for clean numbers.
"""
from __future__ import annotations

import json
import sys
import time

from completeness import minutes_between, summarize
from tarang import ch, compose, job_id, results_path, wait_for_job


def pmu_age_ms() -> int:
    r = ch("SELECT dateDiff('millisecond', max(window_start) + INTERVAL 1 SECOND, now64(3)) AS a FROM tarang.phasor_1s "
           "WHERE window_start > now() - INTERVAL 30 MINUTE")
    return r[0]["a"] if r and r[0]["a"] is not None else 10**9


def wait_fresh(since_ms: int, timeout=600) -> float:
    """Seconds from since_ms until PMU summaries are fresh (< 3 s old) again."""
    while time.time() * 1000 - since_ms < timeout * 1000:
        if pmu_age_ms() < 3000:
            return round((time.time() * 1000 - since_ms) / 1000, 1)
        time.sleep(0.5)
    return float("nan")


def drill(name: str) -> dict:
    assert pmu_age_ms() < 5000, "pipeline must be healthy before a drill"
    t0 = int(time.time() * 1000)
    if name == "taskmanager":
        compose("kill", "flink-taskmanager")  # restart policy brings it back
        time.sleep(2)
        compose("up", "-d", "--no-deps", "flink-taskmanager")
    elif name == "bridge":
        compose("kill", "bridge")
        time.sleep(30)
        compose("up", "-d", "--no-deps", "bridge")
    elif name == "kafka":
        compose("restart", "kafka")
    else:
        raise SystemExit(f"unknown drill {name}")
    # Give the outage a moment to show before polling for recovery.
    time.sleep(5)
    recovered_s = wait_fresh(t0)
    if name == "taskmanager":
        wait_for_job(300)
    print(f"{name}: fresh data again after {recovered_s} s; waiting for minutes to close")
    time.sleep(150)
    lo = (t0 // 60000 - 2) * 60000
    hi = (int(time.time() * 1000) // 60000 - 1) * 60000
    comp = summarize(minutes_between(lo, hi))
    res = {"drill": name, "recovered_s": recovered_s, "completeness": comp,
           "ok": comp.get("missing") == 0 and comp.get("extra") == 0, "job": job_id()}
    print(json.dumps(res, indent=1))
    return res


if __name__ == "__main__":
    which = sys.argv[1] if len(sys.argv) > 1 else "all"
    names = ["taskmanager", "bridge", "kafka"] if which == "all" else [which]
    out = {}
    path = results_path() / "chaos.json"
    if path.exists():
        out = json.loads(path.read_text())
    for n in names:
        out[n] = drill(n)
        results_path().mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(out, indent=1))
        time.sleep(30)
