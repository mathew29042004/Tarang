"""Throughput benchmark on this machine.

Stops the MQTT simulator and runs the same 5,000-device fleet in direct-to-Kafka
mode with shorter reporting intervals, step by step. For each step it records:

* produced: readings per second the simulator got acknowledged by Kafka;
* consumed: records per second entering Flink's first operator;
* backlog growth: produced minus consumed over the step.

Flink keeps up when consumed matches produced. (Kafka consumer-group lag is no use
here, since Flink commits offsets only on checkpoints, and the source's pendingRecords
metric is not reported by this connector version.)
The topology does not change, so the demo data stays consistent.

    python3 bench/throughput.py
"""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import time

from tarang import compose, flink, job_id, results_path

NAME = "tarang-bench-sim"


def vertex_metric(jid: str, name_part: str, metric: str) -> float:
    for v in flink(f"/jobs/{jid}")["vertices"]:
        if name_part in v["name"]:
            m = flink(f"/jobs/{jid}/vertices/{v['id']}/subtasks/metrics?get={metric}&agg=sum")
            return float(m[0]["sum"]) if m else 0.0
    return 0.0


def produced_total() -> float:
    out = subprocess.run(["docker", "exec", NAME, "wget", "-qO-", "http://localhost:9199/metrics"],
                         capture_output=True, text=True).stdout
    m = re.search(r"^tarang_sim_kafka_produced_total (\S+)", out, re.M)
    return float(m.group(1)) if m else 0.0


def step(interval: str, seconds: int) -> dict:
    subprocess.run(["docker", "rm", "-f", NAME], capture_output=True)
    subprocess.run(["docker", "run", "-d", "--rm", "--name", NAME, "--network", "tarang_default", "tarang-go:latest",
                    "tarang-sim", "-devices=5000", "-direct-kafka", "-kafka=kafka:9092", "-fault-every=0",
                    f"-meter-interval={interval}", f"-inverter-interval={interval}", "-http=:9199"],
                   check=True, capture_output=True)
    jid = job_id()
    time.sleep(30)  # warm up
    # Counters, not the per-second gauges: the gauges are noisy and read 0 while a task is busy.
    p0, c0, t0 = produced_total(), vertex_metric(jid, "de-dupe + interval energy", "numRecordsIn"), time.time()
    time.sleep(seconds)
    p1, c1, t1 = produced_total(), vertex_metric(jid, "de-dupe + interval energy", "numRecordsIn"), time.time()
    subprocess.run(["docker", "rm", "-f", NAME], capture_output=True)
    produced = (p1 - p0) / (t1 - t0)
    consumed = (c1 - c0) / (t1 - t0)
    # The backlog grows by whatever was produced but not consumed during the step.
    backlog_growth = int((p1 - p0) - (c1 - c0))
    res = {"interval": interval, "produced_per_s": round(produced), "consumed_per_s": round(consumed),
           "backlog_growth": backlog_growth,
           # produced also counts the ~250/s PMU samples, which go to another topic
           "keeping_up": consumed >= 0.95 * (produced - 300)}
    print(json.dumps(res), flush=True)
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--steps", default="1s,500ms,200ms,100ms")
    ap.add_argument("--seconds", type=int, default=75)
    a = ap.parse_args()
    compose("stop", "simulator")
    results = []
    try:
        for s in a.steps.split(","):
            results.append(step(s, a.seconds))
            time.sleep(30)  # let any backlog drain between steps
    finally:
        compose("start", "simulator")
    kept = [r["consumed_per_s"] for r in results if r["keeping_up"]]
    out = {"devices": 5000, "machine": "laptop, Docker Desktop 8 GB VM, Flink parallelism 2, one TaskManager",
           "steps": results, "max_sustained_records_per_s": max(kept, default=0),
           "note": "100 ms is the simulator's fastest interval; if Flink keeps up there, the simulator is the limit"}
    print(json.dumps(out, indent=1))
    results_path().mkdir(parents=True, exist_ok=True)
    (results_path() / "throughput.json").write_text(json.dumps(out, indent=1))
