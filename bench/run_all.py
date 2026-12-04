"""Every measurement, in one unattended run (about two hours), on a freshly started stack.

    make clean && make up && python3 bench/run_all.py

1. Fault injection off: warm-up, completeness, savepoint upgrade drill, chaos drills.
2. Fault injection on: late-data drill, then an hour of random faults for accuracy and latency.
3. Reconciliation of the lakehouse against the serving layer.
4. Throughput steps (stops the MQTT simulator while it runs).
5. Public-charger check-in pipeline (needs API_BENCH=1 on the api service).
6. docs/RESULTS.md and the README table.
"""
from __future__ import annotations

import subprocess
import sys
import time

from tarang import ROOT, compose, results_path, wait_for_job

PY = sys.executable


def log(msg: str) -> None:
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def run(*args: str) -> None:
    log("run " + " ".join(args))
    subprocess.run([PY, *args], cwd=ROOT / "bench", check=False)


def main(accuracy_minutes: int = 65) -> None:
    for f in results_path().glob("*.json"):
        f.unlink()
    wait_for_job(300)

    log("phase 1: fault injection off")
    compose("up", "-d", "--no-deps", "simulator", env={"TARANG_FAULT_EVERY": "0"})
    time.sleep(300)
    run("completeness.py", "--minutes", "3", "--settle", "1")
    run("savepoint_drill.py")
    time.sleep(30)
    run("chaos.py", "all")

    log("phase 2: fault injection on")
    compose("up", "-d", "--no-deps", "simulator")
    t_faults = time.time()
    time.sleep(180)  # the restart minute itself is incomplete; start the drill after it
    run("late_data.py")
    run("smart_charging.py")
    remaining = accuracy_minutes * 60 - (time.time() - t_faults)
    log(f"collecting random faults for {remaining / 60:.0f} more minutes")
    time.sleep(max(0, remaining))
    run("accuracy.py", "--minutes", str(accuracy_minutes), "--settle", "12")
    run("latency.py", "--minutes", str(accuracy_minutes))
    run("completeness.py", "--minutes", str(accuracy_minutes - 15), "--settle", "12")

    log("phase 3: reconciliation")
    out = subprocess.run(["docker", "compose", "run", "--rm", "--no-deps", "--entrypoint", "java", "flink-taskmanager",
                          "-Xmx700m", "-cp", "/opt/flink/lib/*:/opt/flink/usrlib/tarang.jar",
                          "io.tarang.stream.Reconcile", str(accuracy_minutes), "15"],
                         cwd=ROOT, capture_output=True, text=True)
    log(next((l for l in out.stdout.splitlines() if l.startswith("RECONCILE")), out.stderr[-500:]))

    log("phase 4: throughput")
    run("throughput.py", "--seconds", "60")
    log("phase 5: public-charger check-in pipeline")
    compose("up", "-d", "--no-deps", "api", env={"API_BENCH": "1"})
    time.sleep(8)
    run("community.py")
    compose("up", "-d", "--no-deps", "api", env={"API_BENCH": "0"})

    run("results.py")
    log("done")


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 65)
