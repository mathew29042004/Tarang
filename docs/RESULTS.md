# TARANG: measured results

Generated 2026-12-04 11:00 IST by `bench/results.py` from the JSON in `docs/results/`.
Machine: MacBook (Apple Silicon), Docker Desktop with an 8 GB VM, slim mode (5,000 devices, Flink parallelism 2). Re-run any section with the `make` target named in its heading.

## Latency (`make latency`)

| Stage | n | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|
| PMU sample that completes a rule → event in Kafka | 54 | 575 ms | 631 ms | 669 ms | 712 ms |
| Injected grid fault starts → first event in Kafka | 6 | 975 ms | 1,519 ms | – | 1,591 ms |
| Minute ends → its totals in Kafka | 5253 | 10,761 ms | – | 168,013 ms | – |

The fault-to-event time includes the rule itself: 5 consecutive 100 ms samples for frequency, 3 for a sag. Minute totals wait for the 10 s watermark by design.

## Detection accuracy (`make accuracy`)

Over 39 minutes: **24 of 26** injected faults detected (recall 0.923), **0** false positives (precision 1.0).

| Fault | Injected | Detected | Recall | Median time to detect |
|---|---:|---:|---:|---:|
| CHARGER_FAULT | 1 | 1 | 1.0 | 1.0 s |
| INVERTER_DEGRADED | 2 | 1 | 0.5 | 480.78 s |
| OVER_FREQUENCY | 1 | 1 | 1.0 | 1.3 s |
| TAMPER_COVER | 2 | 2 | 1.0 | 2.34 s |
| TAMPER_REVERSE_FLOW | 2 | 2 | 1.0 | 12.19 s |
| TAP_FAULT | 6 | 6 | 1.0 | 197.64 s |
| TRANSFORMER_OVERLOAD | 10 | 9 | 0.9 | 155.9 s |
| UNDER_FREQUENCY | 1 | 1 | 1.0 | 1.59 s |
| VOLTAGE_SAG | 1 | 1 | 1.0 | 0.91 s |

Transformer events with no injected fault behind them, confirmed by the minute data (real overloads from depot charging, for example): DT_UNDERVOLTAGE 7, DT_OVERLOAD 1

Bypass detection needs a warm-up (3 windows of 3 min) and two low windows, so it takes ~6 min by design.

## No loss, no duplicates (`python3 bench/completeness.py`)

30 consecutive closed minutes: 1,452,240 readings counted, 1,452,240 expected (12 per meter per minute). Missing **0**, extra **0**. 11 of those minutes were completed by late data.

## Late data (`make late-data`)

Gateway DCU-MDU-01-004 (30 meters on DT-MDU-01-004) went offline for 5.0 min. While offline, 169 readings were missing from 5 minutes that had already been published. After the burst upload, **5 of 5** minutes were exact again (max revision 1, readings too late to correct: 0).

## Lakehouse vs serving layer (`make reconcile`)

Latest run 2026-12-03 15:41:43.844: 5,840 transformer-minutes in Paimon, 5,840 in ClickHouse, 0 mismatched, max difference 0 kWh, total 5,073.884 kWh on both sides.

## Smart charging (`make smart-charging`)

Transformer DT-CHN-02-003 (3 chargers) was overloaded for 8 min by a heat wave plus every depot vehicle plugging in at once. Peak loading **188.5%** of its rating. Overload alarm after 143.5 s; first cap (3.7 kW per charger) reached Kafka after **143.4 s**. With the cap in force the loading averaged **92.4%** (max 134.1%). Released afterwards: yes (6 commands).

| Minute | Loading | EV power | Lowest voltage |
|---|---:|---:|---:|
| 10:50 | 16% | 0 kW | 223.4 V |
| 10:51 | 50.2% | 15.6 kW | 195.5 V |
| 10:52 | 188.5% | 93.1 kW | 195 V |
| 10:53 | 185.5% | 92.8 kW | 194 V |
| 10:54 | 145% | 28.4 kW | 194.3 V |
| 10:55 | 133% | 11.2 kW | 201.3 V |
| 10:56 | 134.1% | 11.2 kW | 195.9 V |
| 10:57 | 134% | 7.8 kW | 201.7 V |
| 10:58 | 96.3% | 7.4 kW | 202.6 V |
| 10:59 | 5.2% | 7.4 kW | 202.4 V |
| 11:00 | 150% | 7.4 kW | 218.2 V |
| 11:01 | 52.3% | 57.2 kW | 213.3 V |
| 11:02 | 73% | 86 kW | 213.6 V |

## Savepoint upgrade (`make savepoint`)

Stopped with a savepoint in 9,241 ms, redeployed with a rule change (REVERSE_FLOW_READINGS 3 -> 2), running again after **23.2 s**. 0 EV sessions started before the stop and finished after it, keeping their start time (average None min, None kWh). Minutes around the restart: missing 0, extra 0.

## Chaos drills (`make chaos`)

| Drill | Fresh data again after | Readings missing | Readings extra |
|---|---:|---:|---:|
| taskmanager | 17.9 s | 0 | 0 |
| bridge | 35.7 s | 0 | 0 |
| kafka | 8.7 s | 0 | 0 |

## Public-charger check-in pipeline (`python3 bench/community.py`)

Measured 2026-12-04 10:54 IST with synthetic bench stations (deleted afterwards).

| Measurement | Result |
|---|---|
| Check-in POST → new station state over SSE (200/200) | p50 **153 ms**, p95 201 ms, p99 214 ms |
| API accepted → Flink result in Kafka (n=2212) | p50 133 ms, p99 215 ms |
| Trust filter | impossible travel 1/1 rejected, bursts 2/2 rejected |
| Outage: second broken report → DOWN alert on the map | 228 ms; recovery alert 212 ms |
| Throughput, 32 concurrent clients | **2,379 check-ins/s** accepted (Kafka acks), all 2,000 states in ClickHouse 1.0 s later |

## Throughput (`make throughput`)

laptop, Docker Desktop 8 GB VM, Flink parallelism 2, one TaskManager, checkpoints to local S3 (SeaweedFS). Highest rate Flink kept up with: **5,105 records/s**. Keeps up at ~5,100 readings/s (about 4x the live demo rate). From ~10,000/s it falls behind: aligned checkpoints stall behind queued data and throttle the job (unaligned checkpoints are refused by the Paimon sink; see DECISIONS D13). With checkpoints flowing it drains a backlog at up to ~65,000 records/s.

_1s and 500ms steps: run of 2026-11-30 17:22; 200ms and 100ms: run of 2026-12-03 15:47; peak drain: run of 2026-12-03 10:00. Steps where Flink restarted mid-measurement are excluded._

| Reporting interval | Produced/s | Into Flink/s | Backlog growth | Kept up |
|---|---:|---:|---:|---|
| 1s | 5,105 | 46,264 | -2,472,316 | yes |
| 500ms | 9,965 | 4,794 | 310,885 | no |
| 200ms | 24,559 | 11,995 | 754,624 | no |
| 100ms | 48,101 | 23,362 | 1,486,981 | no |

