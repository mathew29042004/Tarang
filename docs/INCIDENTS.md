# Incidents found while building TARANG

Real problems the drills surfaced, written up the way a production post-mortem would be.

## 1. Half of all readings silently missing after a bridge redeploy

**What happened.** After rebuilding and restarting the MQTT→Kafka bridge, the completeness
check (12 readings per meter per minute) dropped from exactly 52,800 per minute to about
26,000. Nothing failed: no errors, no restarts, consumer lag flat. The late-data drill, run
right afterwards, showed transformers with a third of their readings.

**Why.** The bridge used `tarang-bridge-<hostname>-<n>` as its MQTT client ids, with
persistent sessions (so unacknowledged messages survive a crash) and an MQTT 5 *shared
subscription* (so several connections share the load). A new container has a new hostname,
so the restarted bridge came back as four *new* sessions. The four old sessions were still in
the share group, and Mosquitto kept dealing them their share of messages, queueing them for
clients that would never return. Half the traffic went into those queues.

**Fix.**
* Client ids no longer depend on the host: `-client-prefix` (default `tarang-bridge`) gives
  `tarang-bridge-0..3`, the same after every restart. A restarted bridge resumes its own
  sessions and receives what was queued while it was down; nothing is skipped.
* `-session-expiry` and `-exit-after` make it possible to drain an orphaned session and end
  it: connect with its id and `-session-expiry 0`, receive the queue, disconnect, and the
  broker deletes the session. That recovered the queued readings into Kafka.
* On Kubernetes, the bridge would need ordinal-based ids (a StatefulSet) for the same reason.

**What caught it.** Not monitoring: every per-component metric looked healthy. An end-to-end
invariant did (`bench/completeness.py`). That check now runs after every drill.

## 2. Late readings older than 64 sequence numbers were dropped as "too old"

**What happened.** The recovered readings from incident 1 reached Flink 15+ minutes late and
were thrown away by the de-duplicator.

**Why.** The anti-replay window remembered only 64 sequence numbers per device: 5 minutes for
a meter reporting every 5 s. Anything further back could not be checked against the window,
and the safe choice for an unverifiable reading is to drop it.

**Fix.** The window is now 1,024 sequence numbers, a bitmap of 16 longs per device (128 bytes
of RocksDB state, 12.8 MB for 100,000 devices): about 85 minutes for a meter, safely inside
the 2-hour allowed lateness of the windows downstream. Unit tests cover the word boundaries
(63, 64, 65, 127, 128, 1023, 1024) and an hour-late reading.

## 3. A full replay could let an incomplete minute win

**What happened.** Found while reasoning about how to reprocess incident 1's data, before it
bit: ClickHouse and Paimon kept the row with the highest `revision` per transformer-minute.

**Why.** Revisions count re-emissions *within one run* of the job. Replaying from an earlier
offset starts them at 0 again, so a complete, replayed minute (revision 0) would lose to an
incomplete one from before (revision 1).

**Fix.** Both now keep the most recently emitted row (`ReplacingMergeTree(emitted_at)` in
ClickHouse, `sequence.field = emitted_ms` in Paimon). `revision` stays as information for the UI.

## 4. The first savepoint restore crashed before the job started

**What happened.** The savepoint drill stopped the job with a savepoint (9.1 s), then the
JobManager crash-looped on `standalone-job --fromSavepoint ...` with
`NoSuchMethodError: CommandLine.hasOption(Option)`. A plain start, without the flag, worked.

**Why.** Paimon's catalog needs Hadoop's `Configuration` class, and the usual way to provide
it, `flink-shaded-hadoop-2-uber`, bundles an old Apache Commons CLI. It sat in `lib/` next to
Flink's own and won on the classpath. Only the savepoint option goes through the method that
changed, so everyday starts never noticed.

**Fix.** The Flink image strips `org/apache/commons/cli` out of the Hadoop jar at build time
(`deploy/flink/Dockerfile`). The job then restored from the savepoint taken before the crash,
seven minutes later, with its state and Kafka offsets intact. Without the drill, this would
have surfaced during the first real upgrade.

## 5. The test harness itself lied twice

**Minute boundaries.** The completeness check reported +99 and −99 readings in alternating
minutes, which looked like loss followed by duplication. The simulator stamped each reading
with the 100 ms tick that noticed it was due, so a meter scheduled for :59.98 was stamped
:00.03 and counted in the next minute. Real meters sample on their own clock; readings are
now stamped with their scheduled time and every minute is exact. Lesson: the totals were
right all along; an invariant must be defined over the unit the data is actually bucketed in.

**Restarts that looked like tamper.** After a simulator restart, the bypass detector raised a
burst of "suspected bypass" events and the load chart spiked to over a gigawatt. Each restart
re-drew every household's consumption level and reset meter registers to random values. Levels
now come from the seed and the meter id, registers continue across restarts, and the Flink job
treats any register increase implying more than 200 kW as a reset, not as consumption (a
real-world guard for meter replacements too).

## 6. A 35-second telemetry gap sent event time to infinity

**What happened.** After the chaos drills, the bypass detector never fired again (0 of 3
injected bypasses). Its operators showed an input watermark of `Long.MAX_VALUE`.

**Why.** The reference-data source always reported the maximum watermark, so it would never
hold back the operators it joins. The bridge drill silenced telemetry for 35 s, longer than its
30 s idleness timeout. Flink then took the joined operator's watermark from the reference side
alone, which was infinity. Watermarks never go backwards, so every later reading was "late"
for the bypass windows downstream.

**Fix.** The reference stream now has a normal watermark from its Kafka timestamps and goes
idle after 5 s (`TarangJob.referenceWatermarks`). Rule of thumb: an input that should not
influence event time must be *idle*, never *infinitely ahead*.

## 7. One tampered meter, two alarms

**What happened.** With bypass detection working again, an hour of random faults gave recall
1.0 but precision 0.87: every "false positive" was a `SUSPECTED_BYPASS` on a meter that was
at that moment injected with `TAMPER_REVERSE_FLOW`.

**Why.** A meter running backwards has negative net consumption, which is far below its
baseline, so the peer-comparison rule fired as well. Not wrong, but an operator would get two
differently named tickets for one tampered meter.

**Fix.** Only meters without net metering reach the bypass detector, so any export in a window
means reverse flow. Such windows are now neither judged nor used to update the baseline;
reverse flow is reported by its own rule. Deployed to the running job with a savepoint, which
also exercised Flink's POJO schema evolution (a new field in window state).

## 8. Two measurements that measured the wrong thing

* **Throughput "lag".** The first benchmark read Kafka consumer-group lag, which only moves
  when Flink commits offsets at checkpoints, so it grew at every step, even at idle load. The
  benchmark now uses Flink's own `pendingRecords` metric from the Kafka source and the rate the
  simulator actually got acknowledged.
* **Reconciliation too close to live.** Comparing minutes that ended only 5 minutes earlier
  found 3 mismatches in 9,484: minutes still receiving late corrections from gateway outages of
  up to 8 minutes. Compared 15 minutes behind live, 12,404 of 12,404 matched exactly.

## 9. A performance setting that crashed the job

**What happened.** To fix the stalled checkpoints from the throughput benchmark, buffer
debloating was enabled (unaligned checkpoints are not allowed with the Paimon sink). During the
next throughput run the job restarted with
`IllegalArgumentException: Time should be non negative` thrown from Flink's
`ThroughputCalculator`, inside the debloating timer of a task.

**Why.** Debloating measures throughput over elapsed time; after the laptop slept, the Docker
VM's clock was adjusted and the measured interval came out negative. Flink treats that as a
programming error and fails the task.

**Fix.** Debloating is off. The checkpoint timeout (5 min) and failure tolerance (5) stay, so a
slow checkpoint under load no longer restarts the job. Lesson: every tuning change goes through
the same drills as code, because this one turned "slow under load" into "restarts under load".

## 10. Two frequency faults that were really one

**What happened.** One injected under-frequency fault in 35 was "missed" in a clean accuracy run.

**Why.** The simulator injected it 12 s after the previous one, while the frequency was still
recovering, so the grid never got back inside the band: physically one long excursion, and
Flink correctly reported one event. The simulator now leaves 30 s of normal frequency between
frequency faults, so each label is a distinct excursion.

## 11. Faults that were labelled but never happened

**What happened.** The first accuracy run with the grid-asset features: 41 of 49 faults
detected, 0 false positives. Six of the misses were `TRANSFORMER_OVERLOAD`, one `TAP_FAULT`.

**Why.** Looking at the minute data for each miss, none of those transformers actually went
over 100% (or out of the voltage band). The injection raised household demand to 70% of the
rating and relied on EVs for the rest, but on transformers with one or two small home chargers
there was not enough EV load to tip them over; the tap fault's +13% was cancelled by the
voltage drop on a heavily loaded transformer. The detector was right; the labels were wrong.

**Fix.** Overload injection now checks the charging capacity behind the transformer: enough →
households to 70% plus every EV (the smart-charging case); not enough → a heat wave alone to
~115%. The regulator fault lifts voltage by 16%. Lesson: ground truth needs the same scrutiny
as the system it grades.

## 12. The object store died and the job kept "running"

**What happened.** A Flink upgrade (stop with savepoint) timed out after three minutes with 0 of
54 subtasks acknowledged. The job's checkpoint history showed the previous checkpoint had also
failed, and the TaskManager log was full of `UnknownHostException: seaweedfs`.

**Why.** SeaweedFS (checkpoints, savepoints and the Paimon lakehouse) had been OOM-killed at its
512 MB limit 25 minutes earlier, while other containers were busy, and its service had no
restart policy. Flink tolerates five failed checkpoints and the job kept processing, so the map,
alerts and ClickHouse all looked healthy. Nothing was being made durable: a crash in that window
would have replayed from the last good checkpoint, and Paimon committed nothing.

**Fix.** `restart: unless-stopped`, a 768 MB limit and `GOMEMLIMIT=600MiB` so the Go garbage
collector works to stay under it. Detection: Prometheus rules for no completed checkpoint in
5 minutes, failing checkpoints and the object store being down (SeaweedFS now exposes metrics),
and the control room's pipeline panel shows the age of the last Flink checkpoint. Lesson: a
streaming job can look perfectly live while being entirely non-durable; checkpoint age has to be
a first-class health signal.

## 13. Adding a pipeline made the savepoint unrestorable

**What happened.** After the check-in pipeline was added, restoring from the savepoint failed:
"Cannot map checkpoint/savepoint state for operator 42ddae… to the new program".

**Why.** Every DataStream operator has a fixed uid, but the Paimon writers and committers are
created by the Table API, which leaves uids unset. Flink then hashes an operator from its
position in the graph traversal, and a new source shifts every position after it. Their state
(Paimon writer bookkeeping, already committed at the savepoint) no longer matched anything.

**Fix.** `table.exec.uid.generation = ALWAYS`, so the planner assigns deterministic uids to its
operators, and a one-time restore with `--allowNonRestoredState` (now an option of
`make upgrade` / `bench/upgrade_job.py`). All DataStream state (device dedupe windows, EV
sessions, transformer health, CEP) restored; the job was back in 10.5 s. Lesson: "every stateful
operator has a uid" has to include the operators a framework creates for you.

## 14. Every charger in the Arctic

**What happened.** The new H3 coverage layer drew tall slivers instead of hexagons.

**Why.** This ClickHouse version's `geoToH3` takes (lat, lon); older versions took (lon, lat),
which the query used. Chennai's (80.27, 13.08) became latitude 80.27, near the North Pole,
where a hexagon spans a degree of longitude but a fraction of a degree of latitude. The function
raised no error.

**Fix.** Arguments in (lat, lon) order and both behaviours pinned in the query
(`geotoh3_argument_order = 'lat_lon'`, `h3togeo_lon_lat_result_order = 0`), so a future default
change cannot move the data silently. Checked by the cells' width and height (0.176° × 0.175°
at resolution 5).

## 15. osmium killed by its own bookkeeping

**What happened.** On the full South India extract, the charger filter worked (326 stations) but
the state-boundary and amenity filters were OOM-killed at 1.2 GB.

**Why.** To export ways and relations with geometry, `osmium tags-filter` makes a second pass
for the nodes they reference and remembers them in ID sets. Those sets are allocated in chunks
across the whole OSM id range, so their size follows how widely the ids are spread (boundaries
and shops edited over 15 years), not how many objects match: roughly 1.6 GB here.

**Fix.** Amenities and populated places are filtered as nodes only (`--omit-referenced`, no ID
sets, a few MB). Charging deserts are now measured from where people live (city, town and
village nodes) instead of state polygons, which is also the more useful definition; state
polygons remain available behind `-boundaries` on a machine with the memory. Raising the limit
instead would have risked OOM-killing a neighbour in the 8 GB VM, as in #12.

## 16. A history full of changes that never happened

**What happened.** The first SCD type 2 test ran the same refresh twice over the same extract and
recorded 4 "changed" stations on the second run; after one fix, still 3. The extract also
"found" 326 stations that turned out to be 299.

**Why.** Two separate non-determinisms. (1) `osmium export` writes a closed way twice, as a
LineString and as a MultiPolygon, when its tags do not settle whether it is an area; 27 stations
mapped as building outlines came out twice with slightly different centres, and whichever copy
ClickHouse kept decided the row hash. (2) A station's connector list was collected by iterating a
Go map of OSM tags; Go randomises map order on purpose, so the same station serialised its
connectors in a different order on each run, and a different JSON string is a different hash.

**Fix.** One feature per OSM object (the polygon copy wins) and connectors sorted (fastest
first, then name), each with a unit test; the determinism test calls the parser 200 times.
Verified on the live stack: history reset, three refreshes in a row, exactly one version per
station. Lesson: change data capture is only as good as the determinism of what feeds it; "same
input, same bytes" has to be tested, not assumed.

## 17. A 100 kVA transformer at 41,717%, and a job that forgot everything on restart

**What happened.** During a full audit after the laptop's Docker had been stopped for about four
hours, `/api/transformers` ranked a 100 kVA transformer at 41,717% loading with 34.6 MW of EV
charging. The 15:50 minute held an average of 13.3 MW per transformer against about 51 kW in
every minute after it. The same thing had happened, unnoticed, after an earlier restart at 09:00
(126 MW peak).

**Why.** Two faults combined. (1) The JobManager runs the job in application mode without high
availability, so every container start submitted it fresh: its log said "No checkpoint found
during restore". All keyed state was gone: de-duplication windows, meter registers and the
community station health. (2) The Kafka source then resumed from its committed offsets, rebuilt
each meter's last register from the old readings, and the first new reading's delta covered the
whole four-hour gap. The existing guard only rejected deltas implying more than 200 kW on
average. 155 kWh over four hours is a plausible 39 kW, so it passed and was put in one minute.

**Fix.** (1) `deploy/flink/start-job.sh` asks `LatestCheckpoint` (Flink's own S3 filesystem) for
the newest retained checkpoint whose `_metadata` exists and starts the job from it. `RESTORE_FROM`
still takes precedence, and `AUTO_RESTORE=0` opts out. Drill: the containers were recreated and
the job came back from `chk-13` with all 60 tasks running. (2) A register delta spanning more
than 15 minutes is now a flagged gap, as in meter-data validation (VEE). The per-minute series
has no data for the gap instead of a spike, and the energy is counted in `tarangGapEnergyWh` and
`tarangTelemetryGaps`. The delta logic became a pure function with tests for normal, gap, edge
and reset cases. The bad 15:50 and 09:00 minutes are still in `transformer_1m`. They were left
as they are, not rewritten.

**Lesson.** "Exactly-once" covers a failure the job survives, not a cold start. State recovery
needs a drill of its own, and a plausibility check on rates has to consider over how long the
rate was averaged.

## 18. A CSV export that never worked

`/api/events.csv` returned 502 from the first commit: the query aliased `toString(start_time)
AS start_time`, and in ClickHouse an alias that shares a column's name replaces the column
everywhere in the query, including `WHERE start_time > now() - INTERVAL 24 HOUR`, which then
compared a String with a DateTime. Found by calling every API route during the audit. The
aliases are now distinct, and the audit's route sweep is the check that would have caught it.
