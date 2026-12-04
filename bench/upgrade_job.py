"""Upgrade the running Flink job to a new jar without losing state.

Stops the job with a savepoint, restarts the application cluster with the freshly built image
from that savepoint, and checks that it restored. New operators (with new uids) start empty;
existing ones keep their state because every stateful operator has a fixed uid.

    make jar && docker compose build flink-jobmanager && python3 bench/upgrade_job.py
"""
import os
import sys
import time

from tarang import compose, flink, job_id, wait_for_job


def main() -> None:
    # --allow-non-restored: drop state of operators that no longer exist (or lost their uid).
    allow = "--allow-non-restored" in sys.argv
    location = os.environ.get("SAVEPOINT")
    if location:  # restart from an existing savepoint (e.g. after a failed upgrade)
        return restart(location, allow, time.time())
    jid = job_id()
    if not jid:
        raise SystemExit("no running job")
    t0 = time.time()
    trig = flink(f"/jobs/{jid}/stop", {"targetDirectory": "s3://tarang-lake/savepoints", "drain": False})["request-id"]
    for _ in range(600):
        st = flink(f"/jobs/{jid}/savepoints/{trig}")
        if st["status"]["id"] == "COMPLETED":
            op = st.get("operation", {})
            if "failure-cause" in op:
                raise SystemExit(op["failure-cause"])
            location = op["location"]
            break
        time.sleep(1)
    else:
        raise SystemExit("savepoint timed out")
    print("savepoint", location, f"after {time.time() - t0:.1f} s")
    restart(location, allow, t0)


def restart(location: str, allow: bool, t0: float) -> None:
    compose("up", "-d", "--force-recreate", "flink-jobmanager", "flink-taskmanager", env={"RESTORE_FROM": location, "ALLOW_NON_RESTORED": "1" if allow else ""})
    new = wait_for_job(300)
    restored = flink(f"/jobs/{new}/checkpoints")["latest"].get("restored") or {}
    print("job", new, "restored from", restored.get("external_path"), f"running after {time.time() - t0:.1f} s")
    print(f"keep RESTORE_FROM={location} in the environment only for this restart; later restarts use checkpoints")


if __name__ == "__main__":
    main()
