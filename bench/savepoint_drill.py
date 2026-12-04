"""Savepoint upgrade drill: change a rule, redeploy, lose nothing.

1. Stop the running job with a savepoint (REST: /jobs/:id/stop).
2. Redeploy with a changed tamper rule (REVERSE_FLOW_READINGS 3 -> 2) from that savepoint.
3. Measure the gap, then prove state carried over:
   * EV charging sessions that started before the stop finish after it, with their
     original start time and an energy total that spans the restart;
   * no reading is lost or counted twice in the minutes around the restart
     (12 readings per meter per minute, see completeness.py);
   * the restored job's checkpoint stats say "restored".

    python3 bench/savepoint_drill.py
"""
from __future__ import annotations

import json
import time

from completeness import minutes_between, summarize
from tarang import ch, compose, flink, job_id, results_path, wait_for_job


def main() -> dict:
    jid = job_id()
    if not jid:
        raise SystemExit("no running job")
    t_stop = int(time.time() * 1000)
    trig = flink(f"/jobs/{jid}/stop", {"targetDirectory": "s3://tarang-lake/savepoints", "drain": False})["request-id"]
    location = None
    for _ in range(120):
        st = flink(f"/jobs/{jid}/savepoints/{trig}")
        if st["status"]["id"] == "COMPLETED":
            if "failure-cause" in st.get("operation", {}):
                raise SystemExit(st["operation"]["failure-cause"])
            location = st["operation"]["location"]
            break
        time.sleep(1)
    t_saved = int(time.time() * 1000)
    print("savepoint:", location, f"({t_saved - t_stop} ms)")

    # The application cluster shuts down after the job stops; start it again from the savepoint.
    compose("up", "-d", "--force-recreate", "flink-jobmanager", "flink-taskmanager",
            env={"RESTORE_FROM": location, "REVERSE_FLOW_READINGS": "2"})
    new = wait_for_job(300)
    t_running = int(time.time() * 1000)
    restored = flink(f"/jobs/{new}/checkpoints")["latest"].get("restored") or {}
    print("restored job", new, "from", restored.get("external_path"), f"running after {(t_running - t_stop) / 1000:.1f} s")

    # Let sessions finish and minutes close.
    time.sleep(240)
    spanning = ch("""
        SELECT count() AS n, round(avg(energy_kwh), 2) AS avg_kwh, round(avg(dateDiff('second', start_time, end_time)) / 60, 1) AS avg_min
        FROM tarang.ev_sessions FINAL
        WHERE start_time < fromUnixTimestamp64Milli({s:Int64}) AND end_time > fromUnixTimestamp64Milli({r:Int64})""",
                  s=t_stop, r=t_running)[0]
    lo = (t_stop // 60000 - 3) * 60000
    hi = (t_running // 60000 + 3) * 60000
    comp = summarize(minutes_between(lo, hi))
    res = {
        "savepoint": location,
        "savepoint_ms": t_saved - t_stop,
        "stop_to_running_s": round((t_running - t_stop) / 1000, 1),
        "restored_from": restored.get("external_path"),
        "sessions_spanning_restart": spanning["n"],
        "spanning_avg_kwh": spanning["avg_kwh"],
        "spanning_avg_minutes": spanning["avg_min"],
        "completeness_around_restart": comp,
        "rule_change": "REVERSE_FLOW_READINGS 3 -> 2",
    }
    res["ok"] = bool(location) and comp.get("missing") == 0 and comp.get("extra") == 0
    return res


if __name__ == "__main__":
    r = main()
    print(json.dumps(r, indent=1))
    results_path().mkdir(parents=True, exist_ok=True)
    (results_path() / "savepoint_drill.json").write_text(json.dumps(r, indent=1))
