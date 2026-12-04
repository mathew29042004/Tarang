# TARANG build plan

Each milestone ends with something you can run and demo, plus a measured claim written into
`docs/RESULTS.md` by a script. Nothing goes into the README until a script has measured it.

## Status (2026-11-30)

| Milestone | State | Notes |
|---|---|---|
| M0 Foundations | done | Docker Compose instead of kind locally (8 GB VM; see DECISIONS D12). SeaweedFS instead of MinIO (D11) |
| M1 Fleet + ingestion | done | DCU / charge-point / PDC gateways, 12 fault types with labels, MQTT→Kafka bridge with DLQ |
| M2 Core Flink jobs | done | De-dupe + interval energy, transformer minutes with late corrections, CEP grid rules |
| M3 Stateful depth | done | EV sessions, tamper rules with broadcast state, peer bypass detector, savepoint drill script |
| M4 Lakehouse + serving | done | Paimon written by the streaming job (compaction and snapshot expiry run in the writer, so no Dagster); ClickHouse via Kafka engines; `Reconcile` batch job |
| M5 Map + ops | done | React + MapLibre UI, Grafana dashboard, Prometheus scrape config |
| M6 Cloud scale | written, not run | Kubernetes manifests render, Terraform validates; the paid 100k-device run is not done |
| M7 Polish | done | README, RESULTS, INCIDENTS, DECISIONS, CI workflow |

| M8 Grid-asset features | done | Transformer loading/overload/voltage/reverse power, closed-loop smart charging (Kafka → MQTT → charge-point backend), inverter peer comparison, AMI read success, outage view, load forecast, alert acknowledgement, CSV export |

Changed from the original plan: no Debezium (KAIROS already shows it; reference data comes
through a compacted topic instead), no Trino (reconciliation runs as a Flink batch job), Java
Flink 2.1 rather than 2.2 (Paimon's Flink connector supports up to 2.1).

## Two run modes

| | Slim (laptop, 16 GB) | Full (AWS, load tests) |
|---|---|---|
| Devices | 5,000 | 100,000 |
| Target rate | ~2–5k events/s | 100k+ events/s sustained |
| Kubernetes | kind, 1 node | EKS, 3–6 nodes |
| Kafka | 1 broker (Strimzi) | MSK or Strimzi, 3 brokers |
| Flink | 1 JobManager, 1 TaskManager | 1 JobManager, 4–8 TaskManagers |
| Object store | MinIO | S3 |
| RAM budget | ≤ 9 GB total | — |
| Cost control | — | `make cloud-down` destroys everything; runs are scripted to ~2 h |

The same Helm charts and job jars serve both modes. Only the values files differ.

## Milestones

### M0: Foundations (week 1)
- Monorepo, Makefile, CI (Go tests, Gradle build, Protobuf compatibility check).
- kind cluster with Strimzi Kafka, a schema registry, MinIO and Postgres. `make up` / `make down`.
- Protobuf contracts: `MeterReading`, `InverterReading`, `ChargerEvent`, `PhasorSample`.
- **Proof:** the cluster comes up from nothing in under 5 minutes, and `make down` frees all of its memory.

### M1: Device fleet and ingestion (weeks 2–3)
- Go simulator: topology generator (OSM substations → feeders → transformers → meters),
  load, solar and EV profiles, a per-device sequence number and a local buffer.
- MQTT broker plus a Go bridge to Kafka (batching, zstd compression, rate limiting, bad payloads to the DLQ).
- Fault injector with ground-truth labels written to a separate topic.
- **Proof:** device-to-Kafka p50/p99 latency, events/s on the laptop, and zero loss across a
  bridge restart (counted by sequence numbers).

### M2: Core Flink jobs (weeks 4–6)
- `ingest`: validate, dedupe on `(device_id, seq)` with TTL state, enrich from Debezium broadcast state.
- `load-balance`: 1-minute event-time windows per transformer, feeder and substation (demand,
  solar, net import), with late-data corrections.
- `grid-cep`: frequency and voltage excursion patterns, plus feeder-trip detection.
- **Proof:** trade-style latency probe (sensor timestamp → alert in Kafka); late-data correctness
  (inject 2-hour-late meters and show totals converge); detection precision and recall against the labels.

### M3: Stateful depth (weeks 7–8)
- `ev-sessions`: session windows, charger state machine, fault detection (stuck in "charging"
  with 0 kW, repeated handshake failures).
- `tamper`: CEP plus a transformer-peer baseline, with RocksDB state for 100k keys.
- **Savepoint upgrade drill:** change the tamper rule, take a savepoint, redeploy and show no
  sessions or baselines were lost.
- **Proof:** state size, checkpoint duration (incremental vs full), recovery time after a
  TaskManager is killed.

### M4: Lakehouse and serving (weeks 9–10)
- Paimon bronze, silver and gold tables on MinIO, with Trino for ad-hoc SQL.
- ClickHouse: live 1-minute feeder tables (`ReplacingMergeTree` for corrections) and alert tables.
- Dagster: compaction, snapshot expiry, a nightly reconciliation (ClickHouse vs Paimon
  totals must match), and replaying a day from Kafka.
- **Proof:** query latency on 1B+ rows in ClickHouse; reconciliation diff = 0; replay throughput.

### M5: Live grid map and ops (weeks 11–12)
- React + MapLibre: H3 demand and solar map, substation drill-down, live alert feed over WebSocket.
- Grafana: consumer lag, checkpoint health, end-to-end latency per stage, SLO burn.
- **Proof:** screenshots and a 2-minute demo video, regenerated by a script.

### M6: Cloud scale (weeks 13–14)
- Terraform: VPC, EKS, MSK (or Strimzi), S3, IAM roles for service accounts.
- 100k-device load test, partition-count tuning, autoscaling TaskManagers.
- Chaos drills: broker loss, TaskManager loss, network partition, reconnect storm of a whole substation.
- **Proof:** sustained events/s, p99 alert latency at full load, cost per run, and recovery times.

### M7: Polish (week 15)
- README results table filled from `docs/RESULTS.md`, architecture decision records,
  a "how to run in 10 minutes" section and a blog-style write-up.

## Targets to measure (not claims)

| Metric | Target |
|---|---|
| Sustained ingest (full mode) | ≥ 100k events/s |
| Sensor → grid-event alert | p99 < 1 s |
| Sensor → ClickHouse 1-minute totals | < 70 s after the minute closes |
| Duplicate or lost readings across restarts | 0 |
| Late-data convergence | totals exact once late uploads arrive |
| Tamper detection | precision and recall reported against labels |
| Recovery after TaskManager loss | < 60 s |
| Slim-mode RAM | ≤ 9 GB |

## Decisions still open

1. **Paimon or Iceberg** for the lakehouse. Paimon is the default because it is new for this
   portfolio and fits streaming upserts. Fall back to Iceberg if Trino support blocks something.
2. **EMQX or Mosquitto.** EMQX has better metrics and clustering, Mosquitto is lighter for slim mode.
3. **MSK or Strimzi on EKS.** MSK is more realistic for AWS. Strimzi keeps one setup everywhere and costs less.
