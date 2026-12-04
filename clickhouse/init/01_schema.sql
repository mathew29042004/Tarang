-- TARANG serving layer.
--
-- Pattern for every topic: a Kafka engine table (a consumer, stores nothing), a
-- materialized view that parses each message, and a MergeTree table that keeps it.
-- Flink writes Kafka at-least-once, so every target is a ReplacingMergeTree keyed on
-- the record's deterministic id: a redelivered record replaces itself.

CREATE DATABASE IF NOT EXISTS tarang;

-- ------------------------------------------------------------------ transformer minutes
CREATE TABLE IF NOT EXISTS tarang.transformer_1m
(
    transformer_id    LowCardinality(String),
    feeder_id         LowCardinality(String),
    substation_id     LowCardinality(String),
    window_start      DateTime64(3, 'Asia/Kolkata'),
    import_kwh        Float64,
    export_kwh        Float64,
    solar_kwh         Float64,
    import_kw         Float64,
    export_kw         Float64,
    solar_kw          Float64,
    gross_load_kw     Float64,
    meter_readings    UInt32,
    inverter_readings UInt32,
    min_voltage_v     Float64,
    max_voltage_v     Float64,
    low_voltage       UInt32,
    high_voltage      UInt32,
    ev_kwh            Float64,
    ev_kw             Float64,
    revision          UInt32,
    emitted_at        DateTime64(3, 'Asia/Kolkata'),
    max_event_time    DateTime64(3, 'Asia/Kolkata'),
    kafka_time        DateTime64(3, 'Asia/Kolkata')
)
-- The latest emission wins. Not the highest revision: after a replay from an earlier offset
-- Flink starts revisions at 0 again, and an older, less complete row must not win.
ENGINE = ReplacingMergeTree(emitted_at)
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (substation_id, transformer_id, window_start)
TTL toDateTime(window_start) + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS tarang.q_transformer_1m (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'agg.transformer_1m.v1',
    kafka_group_name = 'clickhouse-transformer-1m', kafka_format = 'JSONAsString', kafka_flush_interval_ms = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS tarang.mv_transformer_1m TO tarang.transformer_1m AS
SELECT
    JSONExtractString(raw, 'transformer_id') AS transformer_id,
    JSONExtractString(raw, 'feeder_id') AS feeder_id,
    JSONExtractString(raw, 'substation_id') AS substation_id,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'window_start_ms')) AS window_start,
    JSONExtractFloat(raw, 'import_kwh') AS import_kwh,
    JSONExtractFloat(raw, 'export_kwh') AS export_kwh,
    JSONExtractFloat(raw, 'solar_kwh') AS solar_kwh,
    JSONExtractFloat(raw, 'import_kw') AS import_kw,
    JSONExtractFloat(raw, 'export_kw') AS export_kw,
    JSONExtractFloat(raw, 'solar_kw') AS solar_kw,
    JSONExtractFloat(raw, 'gross_load_kw') AS gross_load_kw,
    JSONExtractUInt(raw, 'meter_readings') AS meter_readings,
    JSONExtractUInt(raw, 'inverter_readings') AS inverter_readings,
    JSONExtractFloat(raw, 'min_voltage_v') AS min_voltage_v,
    JSONExtractFloat(raw, 'max_voltage_v') AS max_voltage_v,
    JSONExtractUInt(raw, 'low_voltage_readings') AS low_voltage,
    JSONExtractUInt(raw, 'high_voltage_readings') AS high_voltage,
    JSONExtractFloat(raw, 'ev_kwh') AS ev_kwh,
    JSONExtractFloat(raw, 'ev_kw') AS ev_kw,
    JSONExtractUInt(raw, 'revision') AS revision,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'emitted_ms')) AS emitted_at,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'max_event_time_ms')) AS max_event_time,
    _timestamp_ms AS kafka_time
FROM tarang.q_transformer_1m;

-- ------------------------------------------------------------------ PMU seconds
CREATE TABLE IF NOT EXISTS tarang.phasor_1s
(
    substation_id  LowCardinality(String),
    window_start   DateTime64(3, 'Asia/Kolkata'),
    freq_min       Float64,
    freq_max       Float64,
    freq_avg       Float64,
    voltage_pu_min Float64,
    voltage_pu_avg Float64,
    rocof_max_abs  Float64,
    samples        UInt32
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (substation_id, window_start)
TTL toDateTime(window_start) + INTERVAL 7 DAY;

CREATE TABLE IF NOT EXISTS tarang.q_phasor_1s (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'agg.phasor_1s.v1',
    kafka_group_name = 'clickhouse-phasor-1s', kafka_format = 'JSONAsString', kafka_flush_interval_ms = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS tarang.mv_phasor_1s TO tarang.phasor_1s AS
SELECT
    JSONExtractString(raw, 'substation_id') AS substation_id,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'window_start_ms')) AS window_start,
    JSONExtractFloat(raw, 'freq_min') AS freq_min,
    JSONExtractFloat(raw, 'freq_max') AS freq_max,
    JSONExtractFloat(raw, 'freq_avg') AS freq_avg,
    JSONExtractFloat(raw, 'voltage_pu_min') AS voltage_pu_min,
    JSONExtractFloat(raw, 'voltage_pu_avg') AS voltage_pu_avg,
    JSONExtractFloat(raw, 'rocof_max_abs') AS rocof_max_abs,
    JSONExtractUInt(raw, 'samples') AS samples
FROM tarang.q_phasor_1s;

-- ------------------------------------------------------------------ events
CREATE TABLE IF NOT EXISTS tarang.events
(
    event_id        String,
    type            LowCardinality(String),
    severity        LowCardinality(String),
    entity_type     LowCardinality(String),
    entity_id       String,
    substation_id   LowCardinality(String),
    transformer_id  String,
    start_time      DateTime64(3, 'Asia/Kolkata'),
    trigger_time    DateTime64(3, 'Asia/Kolkata'),
    detected_time   DateTime64(3, 'Asia/Kolkata'),
    kafka_time      DateTime64(3, 'Asia/Kolkata'),
    value           Float64,
    detail          String,
    substation_name String,
    city            LowCardinality(String),
    lat             Float64,
    lon             Float64
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(start_time)
ORDER BY (type, event_id);

CREATE TABLE IF NOT EXISTS tarang.q_events (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'grid.events.v1',
    kafka_group_name = 'clickhouse-events', kafka_format = 'JSONAsString', kafka_flush_interval_ms = 250;

CREATE MATERIALIZED VIEW IF NOT EXISTS tarang.mv_events TO tarang.events AS
SELECT
    JSONExtractString(raw, 'event_id') AS event_id,
    JSONExtractString(raw, 'type') AS type,
    JSONExtractString(raw, 'severity') AS severity,
    JSONExtractString(raw, 'entity_type') AS entity_type,
    JSONExtractString(raw, 'entity_id') AS entity_id,
    JSONExtractString(raw, 'substation_id') AS substation_id,
    JSONExtractString(raw, 'transformer_id') AS transformer_id,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'start_ms')) AS start_time,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'trigger_ms')) AS trigger_time,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'detected_ms')) AS detected_time,
    _timestamp_ms AS kafka_time,
    JSONExtractFloat(raw, 'value') AS value,
    JSONExtractString(raw, 'detail') AS detail,
    JSONExtractString(raw, 'substation_name') AS substation_name,
    JSONExtractString(raw, 'city') AS city,
    JSONExtractFloat(raw, 'lat') AS lat,
    JSONExtractFloat(raw, 'lon') AS lon
FROM tarang.q_events;

-- ------------------------------------------------------------------ EV sessions
CREATE TABLE IF NOT EXISTS tarang.ev_sessions
(
    session_id     String,
    charger_id     String,
    substation_id  LowCardinality(String),
    transformer_id String,
    start_time     DateTime64(3, 'Asia/Kolkata'),
    end_time       DateTime64(3, 'Asia/Kolkata'),
    energy_kwh     Float64,
    peak_kw        Float64,
    max_power_kw   Float64,
    end_state      LowCardinality(String)
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(start_time)
ORDER BY (charger_id, session_id);

CREATE TABLE IF NOT EXISTS tarang.q_ev_sessions (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'ev.sessions.v1',
    kafka_group_name = 'clickhouse-ev-sessions', kafka_format = 'JSONAsString', kafka_flush_interval_ms = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS tarang.mv_ev_sessions TO tarang.ev_sessions AS
SELECT
    JSONExtractString(raw, 'session_id') AS session_id,
    JSONExtractString(raw, 'charger_id') AS charger_id,
    JSONExtractString(raw, 'substation_id') AS substation_id,
    JSONExtractString(raw, 'transformer_id') AS transformer_id,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'start_ms')) AS start_time,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'end_ms')) AS end_time,
    JSONExtractFloat(raw, 'energy_kwh') AS energy_kwh,
    JSONExtractFloat(raw, 'peak_kw') AS peak_kw,
    JSONExtractFloat(raw, 'max_power_kw') AS max_power_kw,
    JSONExtractString(raw, 'end_state') AS end_state
FROM tarang.q_ev_sessions;

-- ------------------------------------------------------------------ ground truth from the simulator
CREATE TABLE IF NOT EXISTS tarang.labels
(
    label_id      String,
    fault         LowCardinality(String),
    entity_type   LowCardinality(String),
    entity_id     String,
    substation_id LowCardinality(String),
    start_time    DateTime64(3, 'Asia/Kolkata'),
    end_time      DateTime64(3, 'Asia/Kolkata'),
    note          String
)
ENGINE = ReplacingMergeTree
ORDER BY label_id;

CREATE TABLE IF NOT EXISTS tarang.q_labels (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'sim.labels.v1',
    kafka_group_name = 'clickhouse-labels', kafka_format = 'JSONAsString', kafka_flush_interval_ms = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS tarang.mv_labels TO tarang.labels AS
SELECT
    JSONExtractString(raw, 'label_id') AS label_id,
    JSONExtractString(raw, 'fault') AS fault,
    JSONExtractString(raw, 'entity_type') AS entity_type,
    JSONExtractString(raw, 'entity_id') AS entity_id,
    JSONExtractString(raw, 'substation_id') AS substation_id,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'start_ms')) AS start_time,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'end_ms')) AS end_time,
    JSONExtractString(raw, 'note') AS note
FROM tarang.q_labels;

-- ------------------------------------------------------------------ reference data
CREATE TABLE IF NOT EXISTS tarang.assets
(
    id             String,
    entity_type    LowCardinality(String),
    kind           LowCardinality(String),
    name           String,
    city           LowCardinality(String),
    substation_id  LowCardinality(String),
    feeder_id      String,
    transformer_id String,
    lat            Float64,
    lon            Float64,
    net_metered    UInt8,
    class          LowCardinality(String),
    site_type      LowCardinality(String),
    max_power_kw   Float64,
    rated_kw       Float64,
    nominal_kv     Float64,
    kva            Float64,
    updated_at     DateTime64(3, 'Asia/Kolkata')
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (entity_type, id);

CREATE TABLE IF NOT EXISTS tarang.q_assets (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'reference.assets.v1',
    kafka_group_name = 'clickhouse-assets', kafka_format = 'JSONAsString', kafka_flush_interval_ms = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS tarang.mv_assets TO tarang.assets AS
WITH JSONExtractString(raw, 'entity_type') AS et,
     JSONExtractRaw(raw, multiIf(et = 'substation', 'substation', et = 'transformer', 'transformer', 'device')) AS b
SELECT
    JSONExtractString(raw, 'id') AS id,
    et AS entity_type,
    JSONExtractString(b, 'kind') AS kind,
    JSONExtractString(b, 'name') AS name,
    JSONExtractString(b, 'city') AS city,
    JSONExtractString(b, 'substation_id') AS substation_id,
    JSONExtractString(b, 'feeder_id') AS feeder_id,
    JSONExtractString(b, 'transformer_id') AS transformer_id,
    JSONExtractFloat(b, 'lat') AS lat,
    JSONExtractFloat(b, 'lon') AS lon,
    JSONExtractBool(b, 'net_metered') AS net_metered,
    JSONExtractString(b, 'class') AS class,
    JSONExtractString(b, 'site_type') AS site_type,
    JSONExtractFloat(b, 'max_power_kw') AS max_power_kw,
    JSONExtractFloat(b, 'rated_kw') AS rated_kw,
    JSONExtractFloat(b, 'nominal_kv') AS nominal_kv,
    JSONExtractFloat(b, 'kva') AS kva,
    _timestamp_ms AS updated_at
FROM tarang.q_assets;

-- ------------------------------------------------------------------ readings Flink could not correct
CREATE TABLE IF NOT EXISTS tarang.late_readings
(
    device_id      String,
    transformer_id String,
    seq            UInt64,
    event_time     DateTime64(3, 'Asia/Kolkata'),
    late_by_ms     Int64
)
ENGINE = MergeTree ORDER BY (event_time, device_id) TTL toDateTime(event_time) + INTERVAL 30 DAY;

CREATE TABLE IF NOT EXISTS tarang.q_late (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'telemetry.late.v1',
    kafka_group_name = 'clickhouse-late', kafka_format = 'JSONAsString';

CREATE MATERIALIZED VIEW IF NOT EXISTS tarang.mv_late TO tarang.late_readings AS
SELECT
    JSONExtractString(raw, 'device_id') AS device_id,
    JSONExtractString(raw, 'transformer_id') AS transformer_id,
    JSONExtractUInt(raw, 'seq') AS seq,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'event_time_ms')) AS event_time,
    JSONExtractInt(raw, 'late_by_ms') AS late_by_ms
FROM tarang.q_late;

-- ------------------------------------------------------------------ dead letters (raw bytes + reason)
CREATE TABLE IF NOT EXISTS tarang.dlq
(
    received_at DateTime64(3, 'Asia/Kolkata'),
    key         String,
    error       String,
    bytes       UInt32
)
ENGINE = MergeTree ORDER BY received_at TTL toDateTime(received_at) + INTERVAL 30 DAY;

CREATE TABLE IF NOT EXISTS tarang.q_dlq (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'telemetry.dlq.v1',
    kafka_group_name = 'clickhouse-dlq', kafka_format = 'RawBLOB';

CREATE MATERIALIZED VIEW IF NOT EXISTS tarang.mv_dlq TO tarang.dlq AS
SELECT
    _timestamp_ms AS received_at,
    _key AS key,
    arrayStringConcat(arrayFilter((v, k) -> k = 'error', _headers.value, _headers.name), '') AS error,
    length(raw) AS bytes
FROM tarang.q_dlq;

-- ------------------------------------------------------------------ reconciliation results
CREATE TABLE IF NOT EXISTS tarang.reconciliation
(
    run_at        DateTime64(3, 'Asia/Kolkata'),
    window_from   DateTime64(3, 'Asia/Kolkata'),
    window_to     DateTime64(3, 'Asia/Kolkata'),
    rows_lake     UInt64,
    rows_serving  UInt64,
    kwh_lake      Float64,
    kwh_serving   Float64,
    max_abs_diff  Float64,
    mismatched    UInt64,
    ok            UInt8
)
ENGINE = MergeTree ORDER BY run_at;

-- ------------------------------------------------------------------ smart charging commands
CREATE TABLE IF NOT EXISTS tarang.charging_controls
(
    transformer_id String,
    substation_id  LowCardinality(String),
    limit_kw       Float64,
    until          DateTime64(3, 'Asia/Kolkata'),
    loading_pct    Float64,
    chargers       UInt16,
    reason         String,
    issued_at      DateTime64(3, 'Asia/Kolkata'),
    kafka_time     DateTime64(3, 'Asia/Kolkata')
)
ENGINE = MergeTree ORDER BY (transformer_id, issued_at) TTL toDateTime(issued_at) + INTERVAL 30 DAY;

CREATE TABLE IF NOT EXISTS tarang.q_controls (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'control.charging_limits.v1',
    kafka_group_name = 'clickhouse-controls', kafka_format = 'JSONAsString', kafka_flush_interval_ms = 500;

CREATE MATERIALIZED VIEW IF NOT EXISTS tarang.mv_controls TO tarang.charging_controls AS
SELECT
    JSONExtractString(raw, 'transformer_id') AS transformer_id,
    JSONExtractString(raw, 'substation_id') AS substation_id,
    JSONExtractFloat(raw, 'limit_kw') AS limit_kw,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'until_ms')) AS until,
    JSONExtractFloat(raw, 'loading_pct') AS loading_pct,
    JSONExtractUInt(raw, 'chargers') AS chargers,
    JSONExtractString(raw, 'reason') AS reason,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'issued_ms')) AS issued_at,
    _timestamp_ms AS kafka_time
FROM tarang.q_controls;

-- ------------------------------------------------------------------ operator acknowledgements
CREATE TABLE IF NOT EXISTS tarang.event_acks
(
    event_id String,
    acked_at DateTime64(3, 'Asia/Kolkata'),
    acked_by String,
    note     String
)
ENGINE = ReplacingMergeTree(acked_at) ORDER BY event_id;
