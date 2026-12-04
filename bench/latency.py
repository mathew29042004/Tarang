"""Latency of each stage, from the data already in ClickHouse (no extra load).

* grid alert: PMU sample that completed a pattern -> event in Kafka
* fault to alert: injected fault starts -> first event in Kafka (includes the N-sample rule)
* minute totals: end of the minute -> totals in Kafka (watermark 10 s + window firing)
* PMU freshness: age of the newest 1-s PMU summary in ClickHouse right now

Only events detected while the job was keeping up (detection < 60 s after the
trigger) are counted, so the catch-up after a restart does not skew the numbers.

    python3 bench/latency.py --minutes 60
"""
from __future__ import annotations

import argparse
import json

from tarang import ch, results_path


def q(sql: str, minutes: int) -> dict:
    rows = ch(sql, m=minutes)
    return rows[0] if rows else {}


def main(minutes: int) -> dict:
    grid = q("""
        SELECT count() AS n,
               quantile(0.5)(d) AS p50_ms, quantile(0.95)(d) AS p95_ms, quantile(0.99)(d) AS p99_ms, max(d) AS max_ms
        FROM (SELECT dateDiff('millisecond', trigger_time, kafka_time) AS d FROM tarang.events FINAL
              WHERE entity_type = 'substation' AND kafka_time > now() - INTERVAL {m:UInt32} MINUTE AND d > 0 AND d < 60000)""", minutes)
    fault = q("""
        SELECT count() AS n, quantile(0.5)(d) AS p50_ms, quantile(0.95)(d) AS p95_ms, max(d) AS max_ms
        FROM (
          SELECT l.label_id, min(dateDiff('millisecond', l.start_time, e.kafka_time)) AS d
          FROM tarang.labels AS l
          INNER JOIN (SELECT * FROM tarang.events FINAL WHERE entity_type = 'substation' AND kafka_time > trigger_time) AS e ON e.type = l.fault
          WHERE l.fault IN ('UNDER_FREQUENCY', 'OVER_FREQUENCY', 'VOLTAGE_SAG', 'SUBSTATION_OUTAGE')
            AND l.start_time > now() - INTERVAL {m:UInt32} MINUTE
            AND (l.entity_id = 'GRID' OR l.entity_id = e.entity_id)
            AND e.start_time BETWEEN l.start_time - INTERVAL 5 SECOND AND l.end_time
          GROUP BY l.label_id) WHERE d < 60000""", minutes)
    minute = q("""
        SELECT count() AS n, quantile(0.5)(d) AS p50_ms, quantile(0.99)(d) AS p99_ms
        FROM (SELECT dateDiff('millisecond', window_start + INTERVAL 1 MINUTE, kafka_time) AS d FROM tarang.transformer_1m
              WHERE revision = 0 AND window_start > now() - INTERVAL {m:UInt32} MINUTE AND d > 0 AND d < 300000)""", minutes)
    pmu = q("""
        SELECT dateDiff('millisecond', max(window_start) + INTERVAL 1 SECOND, now64(3)) AS newest_age_ms
        FROM tarang.phasor_1s WHERE window_start > now() - INTERVAL 1 MINUTE""", minutes)
    return {"window_minutes": minutes, "grid_alert_trigger_to_kafka": grid, "fault_start_to_alert": fault,
            "minute_close_to_kafka": minute, "pmu_second_freshness": pmu}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=int, default=60)
    a = ap.parse_args()
    r = main(a.minutes)
    print(json.dumps(r, indent=1))
    results_path().mkdir(parents=True, exist_ok=True)
    (results_path() / "latency.json").write_text(json.dumps(r, indent=1))
