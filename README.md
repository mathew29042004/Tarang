# TARANG: real-time grid and EV-charging telemetry platform

> *Tarang* (तरंग / தரங்கம்) means "wave". The grid's 50 Hz frequency is a wave, and so is a
> flood of telemetry from thousands of devices.

**TARANG streams live telemetry from a simulated Tamil Nadu distribution network**: smart meters
behind data concentrators, rooftop solar inverters, EV chargers and substation PMUs. Gateways
publish Protobuf batches over **MQTT**. A Go bridge moves them into **Apache Kafka**. One
**Java Flink 2.1** job then:

* removes duplicates with a per-device anti-replay window;
* balances demand and solar per transformer every minute, correcting minutes when late data
  arrives;
* raises grid-frequency and voltage alarms with **CEP** within about half a second;
* stitches EV charging sessions and finds faulty chargers;
* catches meter tampering, including a peer-comparison bypass detector;
* watches every distribution transformer's loading and voltage against its rating, and
  **closes the loop with smart charging**: an overloaded transformer gets its EV chargers
  capped (OCPP-style charging profile over Kafka → MQTT) until the load is back to normal;
* finds rooftop inverters producing far less than their neighbours (soiling, failed strings).

Results land in an **Apache Paimon** lakehouse (exactly-once, on S3) and in **ClickHouse** for
a live React + MapLibre grid map. The same images run on **Kubernetes** (Strimzi + Flink
Kubernetes Operator), and **Terraform** creates the AWS environment for full-scale runs.

It continues [SolarAtlas](https://github.com/mathew29042004/SolarAtlas): SolarAtlas estimates
how much power the state's rooftops *could* make, and TARANG shows what they make *right now*.

**Every claim below is measured by a script in `bench/`** and written to
[docs/RESULTS.md](docs/RESULTS.md). The drills and audits found eighteen real problems along the way, including
silent loss of half the data after a redeploy, event time jumping to infinity after a
35-second telemetry gap, and a cold start that dropped all stream state. They are written up as post-mortems in
[docs/INCIDENTS.md](docs/INCIDENTS.md).

<!-- RESULTS:START -->
## Measured (slim mode, one laptop)

| | Result |
|---|---|
| Grid alarm: completing PMU sample → event in Kafka | p50 **575 ms**, p99 **669 ms** (n=54) |
| Injected grid fault → first alarm (includes the 3–5 sample rule) | p50 **975 ms**, max 1591 ms (n=6) |
| Detection against injected faults | **24/26** detected (recall 0.923), 0 false positives (precision 1.0) over 39 min |
| Readings per closed minute vs expected (12 per meter) | **1,452,240 / 1,452,240** over 30 min: 0 missing, 0 duplicated |
| Gateway offline, then burst upload | 5.0 min outage → **5/5** affected minutes exact after correction |
| Paimon lakehouse vs ClickHouse | 5,840 transformer-minutes, **0 mismatched** |
| Driver check-in → updated charger status on every open map | p50 **153 ms**, p99 214 ms; 2,379 check-ins/s |
| Smart charging on an overloaded depot transformer | peak 188.5% → cap after **143.4 s** → **92.4%** average with the cap |
| Savepoint upgrade with a rule change | back in **23.2 s**, 0 EV sessions kept across it, 0 readings lost, 0 duplicated |
| Chaos: Flink TaskManager killed | fresh data after **17.9 s**, 0 lost, 0 duplicated |
| Chaos: MQTT bridge killed for 30 s | fresh data after **35.7 s**, 0 lost, 0 duplicated |
| Chaos: Kafka broker restarted | fresh data after **8.7 s**, 0 lost, 0 duplicated |
| Throughput on the laptop (parallelism 2) | keeps up at **5,105 readings/s**; drains backlog at up to 64,699/s |

Details and method: [docs/RESULTS.md](docs/RESULTS.md).
<!-- RESULTS:END -->

## Architecture

```mermaid
flowchart LR
    subgraph Devices["tarang-sim (Go)"]
        DCU["146 data concentrators<br/>4,400 meters · 450 inverters"]
        CPMS["charge-point backends<br/>150 chargers"]
        PDC["phasor data concentrator<br/>25 PMUs @ 10 Hz"]
        FI["fault injector<br/>+ ground-truth labels"]
    end
    MQ[Mosquitto<br/>MQTT 5]
    BR["tarang-bridge (Go)<br/>validate · DLQ<br/>ack after Kafka ack"]
    subgraph Kafka["Apache Kafka (KRaft)"]
        RAW[(telemetry.raw.v1)]
        PH[(grid.phasor.v1)]
        REF[(reference.assets.v1<br/>compacted)]
        OUT[(grid.events.v1<br/>agg.* · ev.sessions.v1)]
        DLQ[(telemetry.dlq.v1)]
    end
    subgraph Flink["Apache Flink 2.1 · Java 21 · RocksDB"]
        DS["de-dupe (1,024-seq window)<br/>+ interval energy"]
        TM["transformer 1-min windows<br/>late corrections"]
        CEP["CEP: frequency, sag, outage"]
        EV["EV session state machine"]
        MR["tamper rules<br/>(+ broadcast assets)"]
        BP["peer bypass detector"]
        SUP["episode suppression<br/>+ enrichment"]
    end
    LAKE[("Apache Paimon on S3<br/>bronze · silver · gold")]
    CH[(ClickHouse)]
    API["tarang-api (Go)<br/>JSON + SSE"]
    UI[React + MapLibre<br/>live grid map]

    DCU & CPMS & PDC --> MQ --> BR
    BR --> RAW & PH
    BR -. rejected .-> DLQ
    FI --> REF
    RAW --> DS --> TM & EV & MR
    MR --> BP
    PH --> CEP
    REF -- broadcast --> MR & SUP
    CEP & EV & MR & BP --> SUP
    TM & SUP & EV --> OUT
    DS & TM & EV & SUP --> LAKE
    OUT --> CH --> API --> UI
    OUT -- live events --> API
```

The public-charger side is a second, independent pipeline on the same stack, fed by real data:

```mermaid
flowchart LR
    OSM["Geofabrik South India extract<br/>(daily, 560 MB)"] --> ING["tarang-chargers (Go + osmium)<br/>stations · nearby places · deserts"]
    ING --> PC[(ClickHouse<br/>public_chargers)]
    ING -- "SCD type 2 (SQL anti-joins)" --> HIST[(public_chargers_history)]
    DRV["drivers' check-ins<br/>(browser)"] --> API2["tarang-api<br/>validate · rate-limit"]
    API2 --> CK[(community.checkins.v1)]
    CK --> TF["Flink: trust filter<br/>keyed by client<br/>impossible travel · bursts"]
    TF --> SH["Flink: station health<br/>keyed by station<br/>decayed reliability · wait · outages"]
    TF -. rejected .-> RJ[(community.rejected.v1)]
    SH --> SS[(community.station_status.v1<br/>compacted)]
    SH --> AL[(community.alerts.v1)]
    SS & AL & RJ & CK --> CH2[(ClickHouse<br/>Kafka engines)]
    SS & AL -- SSE --> MAP["charger finder<br/>every open map"]
    PC & HIST & CH2 --> API2
```

## Features at a glance

| Area | What TARANG does | Why real utilities need it |
|---|---|---|
| Grid stability | Under/over-frequency, voltage sag and substation outage alarms from 10 Hz PMU data, in under a second | Frequency outside 49.90–50.05 Hz needs action within seconds |
| Transformer health | Loading vs kVA rating, overload alarm, low/high voltage (230 V ± 6%), reverse power from rooftop solar | Overload shortens transformer life; rooftop solar already equals 35% of peak demand in Kerala |
| Smart charging | Overloaded transformer with chargers behind it → per-charger cap that fits 85% of the rating, refreshed while needed, released below 75% | Coordinated charging is the cheapest fix for EV-driven transformer congestion |
| Revenue protection | Cover-open, reverse flow without net metering, peer-comparison bypass | Theft and tampering are a major share of distribution losses |
| EV operations | Charging sessions, faults, stuck chargers, failed plug-ins | Charge-point uptime and session data |
| Rooftop solar | Inverter specific yield vs neighbours under the same sky | Finds soiling and failed strings without irradiance sensors |
| AMI operations | Read success per data concentrator; late uploads corrected, not dropped | Read rate is a core AMI KPI |
| Outage view | Customers without power, from substation outages confirmed by live PMU voltage | The first number a control room asks for |
| Load forecast | Next 30 minutes of state load (Holt smoothing), shown with its own measured 15-minute-ahead error | Dispatch planning; an honest error bar instead of a pretty line |
| Public charger finder | Real public EV charging stations across South India (OpenStreetMap, refreshed daily from the Geofabrik extract; Open Charge Map too with a free key). Nearest to your live location, vehicle-aware compatibility and charge time/cost, live status from driver check-ins pushed to every open map over server-sent events, reliability score, trip planner with least-time charging stops that accounts for live weather, wind and hills (Open-Meteo), charging-session timer with notifications, nearby food/toilets/ATMs, charging-desert map, favourites and share links | What ABRP, PlugShare, Tata EZ Charge and Statiq give drivers, built on open data; your location stays in the browser |
| Control room | Live map, alert feed with acknowledgement and CSV export, transformer loading, smart-charging status, pipeline health | One screen for operators |

## The engineering problems, and how they are solved

| Problem | Approach |
|---|---|
| **Duplicates.** MQTT QoS 1 redelivers, gateways resend batches, the bridge retries | Per-device anti-replay window in keyed state: highest sequence number plus a 1,024-bit bitmap. A redelivered reading is dropped; an out-of-order but new one is kept, even an hour late |
| **Late data.** A data concentrator loses its backhaul for minutes, then uploads everything at once | Event time with a 10 s watermark and 2 h allowed lateness. A custom trigger coalesces a burst into one correction per window, and ClickHouse and Paimon keep the latest emission |
| **Exact totals.** Devices report irregularly; averaging kW is wrong | Each reading carries its *interval energy* (register difference, computed in state). Windows sum kWh, which is exact under gaps and duplicates |
| **Sub-second grid alarms vs. buffered meters** | PMUs get their own topic and a 250 ms watermark. CEP rules need N consecutive samples, so one noisy sample never raises an alarm |
| **Meter bypass.** Consumption drops, but so does the whole street when it rains | Each meter's ratio to its own baseline, compared with the median of its transformer peers; two low windows in a row |
| **Fast alerts vs. exactly-once** | At-least-once Kafka sinks with deterministic keys (an exactly-once sink would add 30 s). Idempotent consumers. Exactly-once Flink state and Paimon through checkpoints |
| **Upgrades without losing state** | Fixed operator uids, savepoints, and a drill that changes a rule and redeploys with every open EV session and dedupe window intact |
| **Proving it** | Every injected fault is labelled. Every minute must hold exactly 12 readings per meter. Lakehouse and serving layer are reconciled minute by minute |

## Run it

Needs Docker (Desktop with 8 GB is enough) and Python 3 for the bench scripts (stdlib only).
Go, Java and Node all build inside Docker.

```bash
make up
```

* Live grid map: http://localhost:8080
* Flink: http://localhost:8081
* ClickHouse: http://localhost:8123 (user `tarang`, password `tarang`)
* `make obs` adds Prometheus and Grafana (http://localhost:3000, dashboard "TARANG pipeline")

The **Find a charger** tab (http://localhost:8080/#chargers) lists the real public chargers of South
India. Press *Use my location* to see the nearest ones and open directions. Stations come from
OpenStreetMap; put `OCM_API_KEY` (a free key from openchargemap.org) in `.env` (see
`.env.example`) to add Open Charge Map. The two are conflated rather than de-duplicated: when both
map the same site (one-to-one, closest first, within 60 m, or 150 m when the names share a
distinctive word), the station keeps its OpenStreetMap id and location and takes the power,
connectors and operator OpenStreetMap lacks from Open Charge Map; per-run match counts go to
`public_charger_runs`. Indian operators do not publish live occupancy openly, so "live" status comes from
drivers' check-ins (as on PlugShare), processed as a stream: the API produces each check-in to
Kafka; Flink drops implausible ones (the same client at two stations further apart than 150 km/h
allows, or bursts) and keeps each station's health in keyed state: reliability with a 14-day
half-life, an expected wait that fades after 45 minutes, and an outage when two different
drivers report it broken within an hour. The new state reaches every open map over SSE in
p50 153 ms (measured). The *Network* tab shows the pipeline's own health, outages, H3 hexagon
coverage (computed in ClickHouse), the station list's history (SCD type 2) and a data-quality
report. That report is a finding in itself: of 299 stations in OpenStreetMap only 1–18% per state
record their power, so "DC fast" is unknown for 94% of them, and Telangana has 4 stations mapped.
Charging deserts are therefore drawn as distance to *any* charger from places where people live.

*Plan a trip* routes with the public OSRM router, places chargers within 6 km of the route and
runs a least-time search over (charger, battery level) states: charge only what the next leg needs,
or fill up to 80% at a fast DC charger when the next one is slow. With *live weather and hills* on,
it samples elevation and current weather every ~10 km from Open-Meteo and plans in
"flat, calm-equivalent" kilometres: climbing at 85% drivetrain efficiency with 60% regenerated
downhill, aerodynamic drag scaled by headwind, and heat, cold and rain penalties. Coimbatore → Ooty
(2,100 m of climbing) needs about 88% more energy than the flat estimate, which is the difference
between arriving and not. These are stated physical approximations, not a per-model consumption
curve like ABRP's.

Trigger a specific fault and watch it on the map:

```bash
curl -X POST "localhost:9101/inject?fault=UNDER_FREQUENCY"
```

Fault names: `UNDER_FREQUENCY` `OVER_FREQUENCY` `VOLTAGE_SAG` `SUBSTATION_OUTAGE` `BACKHAUL_LOSS`
`DUPLICATE_BATCH` `TAMPER_COVER` `TAMPER_REVERSE_FLOW` `TAMPER_BYPASS` `CHARGER_FAULT`
`CHARGER_STUCK` `HANDSHAKE_FAILURES` `TRANSFORMER_OVERLOAD` `TAP_FAULT` `INVERTER_DEGRADED`.
`make smart-charging` overloads a depot transformer and prints the loop closing minute by minute. Set `TARANG_TOD_OFFSET=6h` before `make up` to see midday
solar during an evening demo.

`make smoke` checks the running stack end to end (every API route, plausible numbers, a running
Flink job with a recent checkpoint, the live stream). The JobManager resumes from the newest
retained checkpoint whenever it starts, so stopping Docker and starting it again keeps all
stream state ([INCIDENTS.md #17](docs/INCIDENTS.md)).

Proof targets: `make test`, `make status`, `make accuracy`, `make latency`, `make late-data`,
`make reconcile`, `make savepoint`, `make chaos`, `make throughput`, then `make results` to
regenerate [docs/RESULTS.md](docs/RESULTS.md).

## Stack

| Layer | Choice |
|---|---|
| Devices | Go simulator: deterministic topology on 22 real city centres, IST load profiles, clear-sky solar with cloud random walk, Poisson EV arrivals, 12 fault types with labels |
| Ingestion | MQTT 5 (Mosquitto), shared subscription, Protobuf contract checked by `buf breaking` in CI |
| Log | Apache Kafka 4 (KRaft) |
| Processing | Apache Flink 2.1, Java 21, DataStream + CEP + Table API, RocksDB incremental checkpoints |
| Lakehouse | Apache Paimon 1.4 on S3 (SeaweedFS locally) |
| Serving | ClickHouse with Kafka-engine ingestion, ReplacingMergeTree |
| API / UI | Go (JSON + server-sent events), React 19 + MapLibre 6, hand-rolled SVG charts |
| Platform | Docker Compose (laptop), Kubernetes with Strimzi + Flink Kubernetes Operator (kustomize), Terraform for AWS (VPC, EKS, S3, IRSA) |
| Observability | Prometheus metrics from bridge, simulator, Flink and ClickHouse; Grafana dashboard |
| Tests | 34 Flink tests (incl. check-in trust filter, station health and telemetry-gap handling, with snapshot/restore), Go tests for the simulator contract, topology, the API's check-in path (validation, rate limit, retry after a broker failure) and charger ingestion (OSM/Open Charge Map conflation, deterministic output, desert grid; operator harnesses, snapshot/restore, MiniCluster pipelines), `make smoke` for the running stack (every route, data plausibility, Flink checkpoints, SSE), 16 UI tests for the trip planner, energy model, opening hours and vehicle compatibility (vitest), CI for all of it |

## Repository

```
schemas/      Protobuf contract (+ buf lint/breaking config)
go/           tarang-sim, tarang-bridge, tarang-api, topology generator
flink-jobs/   the streaming job, the reconciliation job, tests
clickhouse/   serving schema (Kafka engines + materialized views)
ui/           React + MapLibre live map
bench/        status, accuracy, latency, completeness, late-data, savepoint, chaos, throughput, results
deploy/       flink image, local configs, Grafana, k8s (base + local/aws overlays), aws (Terraform)
docs/         RESULTS, INCIDENTS, DECISIONS, PLAN
```

## Honest limits

* The whole slim stack runs on one laptop with Flink parallelism 2. The Kubernetes manifests
  render and the Terraform validates, but the 100,000-device cloud run has not been executed
  (it costs money); its numbers are not claimed anywhere.
* The network is synthetic: substations are placed around real city centres, not taken from
  utility data. Solar uses a clear-sky curve with random clouds, not NASA irradiance.
* Without Flink high availability (Kubernetes HA is configured in `deploy/k8s`), a JobManager
  restart in Compose resumes from committed Kafka offsets but not from Flink state. Use the
  savepoint path for planned restarts.

All people, meters and readings are synthetic. TARANG has no affiliation with TNPDCL, TANGEDCO,
Grid-India or any utility.
