"""One-screen health check of the running stack:  python3 bench/status.py"""
from tarang import ch, flink, job_id

tables = ["assets", "transformer_1m", "phasor_1s", "events", "ev_sessions", "labels", "late_readings", "dlq"]
print("ClickHouse rows")
for t in tables:
    print(f"  {t:16s} {ch(f'SELECT count() AS n FROM tarang.{t}')[0]['n']:>10}")

print("\nFreshness")
for row in ch("""
    SELECT 'transformer_1m' AS t, max(window_start) AS newest, dateDiff('second', max(window_start), now()) AS age_s FROM tarang.transformer_1m
    UNION ALL SELECT 'phasor_1s', max(window_start), dateDiff('second', max(window_start), now()) FROM tarang.phasor_1s"""):
    print(f"  {row['t']:16s} newest {row['newest']}  ({row['age_s']} s old)")

jid = job_id()
print("\nFlink job:", jid or "not running")
if jid:
    c = flink(f"/jobs/{jid}/checkpoints")
    print("  checkpoints", c["counts"])
    last = (c.get("latest") or {}).get("completed")
    if last:
        print(f"  latest: {last['state_size'] / 1e6:.1f} MB state, {last['end_to_end_duration']} ms, {last['external_path']}")
    failed = (c.get("latest") or {}).get("failed")
    if failed:
        print("  last failure:", failed.get("failure_message", "")[:300])
