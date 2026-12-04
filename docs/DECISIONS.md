# Design decisions

Short records of the choices that shape TARANG: what was chosen, what was not, and why.

## D1. Data concentrators publish over MQTT; Kafka sits behind a bridge
Real smart meters do not talk to Kafka. They reach a data concentrator (DCU) over RF mesh or
PLC, and the DCU uploads batches over a cellular backhaul, typically MQTT. TARANG models that:
one DCU per distribution transformer publishes a Protobuf `TelemetryBatch` every second, and a
stateless bridge validates it and writes one Kafka record per reading. The bridge acknowledges
an MQTT message only after Kafka has acknowledged every record in it, so delivery is
at-least-once end to end; duplicates are removed in Flink. A direct-to-Kafka mode exists only
for the throughput benchmark.

## D2. Separate topic and watermark for PMUs
Meters buffer and upload late; PMUs are GPS-synchronised and stream at 10 Hz. One watermark
for both would force a choice between dropping meter data (tight watermark) and slow grid
alarms (loose watermark). PMU samples go to `grid.phasor.v1` with a 250 ms out-of-orderness
bound; everything else to `telemetry.raw.v1` with 10 s plus 2 hours of allowed lateness.

## D3. Sum energy, do not average power
Transformer-minute totals add up the *interval energy* of each reading (the difference of the
meter's cumulative register from its previous reading), computed in keyed state. Summing kWh
is exact however irregularly devices report and survives duplicates and gaps; averaging kW is
not. Demand in kW is derived from the energy at the end.

## D4. Late data corrects, it does not get dropped
Windows keep their state for 2 hours after closing. A late reading re-fires its window, and a
custom trigger (`CoalescingLateTrigger`) collapses a burst of late readings into one
correction per 2 s instead of one per reading. Each correction carries a `revision`, and the
serving layer keeps the latest emission. Readings later than 2 hours go to
`telemetry.late.v1` so they are counted, never silently lost.

## D5. At-least-once Kafka sinks with deterministic keys, exactly-once state
Exactly-once Kafka sinks only make output visible at checkpoint time (every 30 s), which would
make a sub-second alarm a 30-second alarm. Instead every output record has a deterministic key
(event id = hash of type, entity and episode start; minute key = transformer + window start)
and every consumer is idempotent on it (ReplacingMergeTree in ClickHouse, de-duplication by id
in the UI). Flink state and the Paimon lakehouse are exactly-once through checkpoints.

## D6. Flink CEP for grid events, plain keyed state for the rest
Grid rules are sequence patterns ("5 consecutive samples below 49.90 Hz within 2 s"), which is
what CEP is for. The EV charger rules are a state machine and the bypass rule is a peer
comparison over windows; both are clearer as `KeyedProcessFunction` / `ProcessWindowFunction`
code with their logic in pure, unit-tested methods.

## D7. Peer comparison for meter bypass
A meter whose consumption halves is not suspicious if its whole street halved too (rain, power
cut, a holiday). The detector compares each meter's ratio to its own baseline with the median
ratio of the other meters on the same transformer, and needs two low windows in a row.

## D8. Apache Paimon for the lakehouse
KAIROS (an earlier project) uses Iceberg via Spark. Paimon is written for streaming upserts
from Flink: primary-key tables with an LSM layout, a `sequence.field` that resolves out-of-order
updates, and commits on each Flink checkpoint. Paimon needs Hadoop's `Configuration` class on
the classpath even without HDFS; the image adds `flink-shaded-hadoop-2-uber` for it.

## D9. ClickHouse for serving, fed by its own Kafka consumers
ClickHouse reads Flink's output topics through Kafka engine tables and materialized views, so
there is no extra loader service. Output topics use `LogAppendTime`, so the stored Kafka
timestamp is the moment the record reached the broker, which makes end-to-end latency
measurable in SQL.

## D10. Reference data as a compacted topic in broadcast state
Which meters are registered for net metering, where each substation is: the simulator (in a
real utility, the asset registry) publishes it to a compacted topic. Flink holds all of it in
broadcast state. The reference source has its own watermark and is marked idle after 5 s, so
the operators it joins follow the telemetry watermark. (It used to report the maximum
watermark, which broke event time after a telemetry gap: docs/INCIDENTS.md #6.) KAIROS already demonstrates Debezium CDC, so TARANG
does not repeat it.

## D11. SeaweedFS instead of MinIO locally
MinIO stopped publishing its community Docker image in 2025. SeaweedFS provides the S3 API for
checkpoints, savepoints and the Paimon warehouse; in the cloud it is plain S3 through IRSA.

## D12. Docker Compose for the laptop, Kubernetes manifests for the cloud
The laptop has an 8 GB Docker VM: Kafka, Flink, ClickHouse, the object store and the apps fit,
Kubernetes plus two operators on top would not. The same images run on Kubernetes through
Strimzi and the Flink Kubernetes Operator (`deploy/k8s`), with `upgradeMode: savepoint` so the
operator performs the savepoint upgrade drill automatically. Terraform (`deploy/aws`) creates
the EKS environment for the full-scale run.

## D13. Aligned checkpoints with buffer debloating (Paimon forbids unaligned)
Under heavy load the throughput benchmark showed aligned checkpoint barriers stuck behind
queued records: 3 completed checkpoints in 13 minutes, which throttled the whole job. The usual
remedy, unaligned checkpoints, is rejected by the Paimon sink at job submission
("Paimon sink currently does not support unaligned checkpoints"). TARANG keeps aligned
checkpoints with a 5-minute checkpoint timeout and a tolerance of 5 failed checkpoints, so a
slow checkpoint under load does not restart the job. Buffer debloating (smaller in-flight
buffers, so barriers wait behind less data) was tried and removed after it crashed the job
(docs/INCIDENTS.md #9). If the lakehouse
moved to a separate job reading Kafka, the low-latency job could use unaligned checkpoints.

## D14. Smart charging as a closed loop through the same pipeline
The transformer-health operator already knows each transformer's loading every minute and,
from broadcast state, how many chargers sit behind it. On an overload it emits a command to
`control.charging_limits.v1`: a per-charger cap chosen so that the rest of the load plus the
EVs fits in 85% of the rating (never below 3.7 kW, where most cars stop charging). The bridge
forwards commands to the charge-point backend over MQTT (`tarang/ctl/v1/<transformer>`, outside
the telemetry topic filter); the simulator applies them and reports the cap back in a new
`power_limit_kw` field of `ChargerStatus` (a compatible Protobuf change). Every cap carries an
expiry (15 min), so a crashed controller cannot leave chargers throttled forever, and it is
refreshed each minute while needed and released after 3 minutes below 75%. Alarms and control
use first emissions only, so a late correction of an old minute never re-triggers either.

## D15. Transformers sized for diversity, like real ones
Ratings are standard sizes (25 to 630 kVA) chosen from the diversified peak behind each
transformer, with chargers counted at 35% of their power. That planning assumption is the
reason depot charging overloads transformers in practice, and it makes the overload and
smart-charging features meaningful instead of decorative. Meter voltage follows loading
(about 7% drop at full load, a rise when solar pushes power back), so overload also shows up
as low voltage, as it does in the field.

## D16. Inverter health by peer comparison
Inverters under the same substation share the sun and the clouds. Comparing each one's specific
yield (kWh per kW installed) with the median of its neighbours cancels the weather without any
irradiance sensor, the same idea as AC-side fleet analytics. Windows where the neighbours
themselves produce little (night, thick cloud) are not judged.

## D17. Public charger data: open sources, honest about what they lack
The charger finder uses OpenStreetMap through the Overpass API (always) and Open Charge Map
(with a free key). One region-wide query fetches every station; per-state queries only confirm
the state, because the shared Overpass servers rate-limit the heavier area queries, and a
nearest-town lookup covers any state whose query failed. Stations that both sources list within
60 m are kept once. Coverage is thin compared with reality (295 stations, where government
figures count thousands), and neither source carries live occupancy: Indian operators keep that
in their own apps and OCPI roaming links. The page says both things plainly. The user's
location never leaves the browser: distances are computed client-side and navigation hands
off to Google Maps or OpenStreetMap.

## D18. Charger ingestion from the daily Geofabrik extract, Overpass as fallback

The public Overpass API was at capacity or returned 502 for most refreshes, and per-state queries
still timed out. The ingester now downloads the Geofabrik southern-zone extract (~560 MB, daily,
`If-Modified-Since`), filters it with osmium (`amenity=charging_station`, battery swapping and
fuel stations tagged with electricity) and takes states from admin_level=4 boundaries by
point-in-polygon. The same pass computes amenities within 300 m and a 0.1° grid of distance to the
nearest DC and any charger (charging deserts). osmium is not packaged for Alpine, so this image is
Debian-slim. Overpass remains the fallback when the download fails.

## D19. Live status from driver check-ins, pushed rather than polled

There is no open real-time occupancy feed for Indian chargers. Check-ins (working / waiting / busy /
broken, minutes waited, comment) are rate-limited per client and station, stored with a salted,
per-process client hash (not linkable across restarts) and broadcast on the existing SSE stream
as a `checkin` event, so every open map updates within a second; a 60 s poll is only a backup.
Reliability is a Bayesian average (two imaginary reports each way) so one report cannot make a
station 0% or 100%.

## D20. Least-time trip planning with live conditions

A greedy "drive until low, charge to 80%" planner chose a pointless stop at km 1 and long AC
sessions. The planner is a label-setting search over (charger, battery level in 2.5% buckets) with
two charging choices per stop: just enough for the next leg, or fill to the cap. Live conditions
from Open-Meteo (elevation, temperature, wind, rain) are folded in by mapping road distance to
flat, calm-equivalent distance, so the planner itself stays a pure function with unit tests.
It runs in the browser: the route and weather requests go from the user's browser only when they
plan a trip, and nothing about their location is stored on the server.

## D21. Check-ins as a stream: Kafka is the source of truth, Flink owns the state

The first version wrote check-ins to ClickHouse from the API and computed status with a
`GROUP BY` on every request. Now the API only validates (known station, rate limit) and produces
to `community.checkins.v1` with acks; Flink keys by client for a trust filter (impossible travel
over 150 km/h, bursts over 6 in 10 min) and by station for health (14-day half-life decayed
reliability, 45-minute decayed expected wait, outage when two distinct drivers report it broken
within an hour). Results go to a compacted status topic, alerts and rejections to their own
topics, and ClickHouse reads all of them with Kafka engines. Consequences: one replayable log
rebuilds every view; the cross-station patterns (one client at two cities in 20 minutes) need
keyed state that a request-time query cannot have; and the map is pushed the authoritative state
rather than a guess. Measured: p50 153 ms from a driver's POST to every open map, 2,379
check-ins/s through the API (docs/RESULTS.md). Versions are per-station emission counters, so a
replay after failure writes identical rows (idempotent in ReplacingMergeTree).

## D22. SCD type 2 for the station list, computed inside ClickHouse

Stations appear, change power or connectors, and disappear from OpenStreetMap. Overwriting a
ReplacingMergeTree loses that, and removed stations lingered forever. After each refresh the
ingester runs three idempotent `INSERT … SELECT` statements with anti-joins on a hash of the
attributes drivers care about: open versions for new or changed rows, close versions that no
longer match, mark ids that vanished as removed. Nothing is pulled into Go. Re-running a refresh
changes nothing: verified with three consecutive refreshes over the same extract (exactly one
version per station), after fixing two sources of non-determinism that first produced phantom
changes (docs/INCIDENTS.md #16).

## D23. H3 for coverage, a plain grid for deserts

Coverage uses ClickHouse's built-in H3 (equal-area hexagons, resolutions 4–6), aggregated on the
server with no user location involved. Deserts keep a 0.1° grid restricted to cells with a city,
town or village, because the question is "people far from a charger", and the nearest-charger
distance per cell is cheap to compute in the ingester for a few thousand cells.

## D24. Conflate Open Charge Map into OpenStreetMap instead of dropping duplicates

The first version dropped any Open Charge Map station within 60 m of an OpenStreetMap one. That
threw away exactly what OpenStreetMap lacks in India: 94% of its stations here have no power tag,
so "DC fast" was unknown for almost all of them, and Open Charge Map usually records connectors,
power and the operator. Now a matched pair becomes one station: the OpenStreetMap id (check-ins
and the SCD history are keyed on it) and location, with only the empty fields filled from Open
Charge Map; the OCM id is kept in `matched_id` and both are linked from the station card.

Matching is greedy one-to-one by distance: within 60 m, or within 150 m if the names or operators
share a word that is not generic ("charging", "station", "ev" and similar are ignored). Further
OCM pins within 60 m of an already matched station are counted as OCM duplicates and dropped.
Open Charge Map's state field is free text, so the state comes from the nearest town, and towns
just outside South India (Goa, southern Maharashtra and Odisha) are listed with no state, so
stations in the bounding box margin are dropped. The trade-off: a greedy match can pair the wrong
two pins where several sites sit within 60 m (a mall and the fuel station opposite); the counts
recorded for each run make that measurable. Enriched stations show up once as "changed" in the
SCD history, which is accurate: their recorded details did change.
