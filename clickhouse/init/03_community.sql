-- Public-charger community pipeline: ClickHouse reads Kafka; nothing writes these tables directly.
--
--   community.checkins.v1        ─► charger_checkins        (raw, a year)
--   community.station_status.v1  ─► station_status          (latest per station, ReplacingMergeTree)
--                                └► station_status_log      (every emission, for latency and audit)
--   community.alerts.v1          ─► community_alerts
--   community.rejected.v1        ─► checkins_rejected

ALTER TABLE tarang.charger_checkins ADD COLUMN IF NOT EXISTS checkin_id String DEFAULT '';
ALTER TABLE tarang.charger_checkins ADD COLUMN IF NOT EXISTS source LowCardinality(String) DEFAULT 'web';

CREATE TABLE IF NOT EXISTS tarang.q_checkins (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'community.checkins.v1',
    kafka_group_name = 'clickhouse-checkins', kafka_format = 'JSONAsString', kafka_flush_interval_ms = 500;

CREATE MATERIALIZED VIEW IF NOT EXISTS tarang.mv_checkins TO tarang.charger_checkins AS
SELECT
    JSONExtractString(raw, 'station_id') AS station_id,
    JSONExtractString(raw, 'status') AS status,
    toUInt16(JSONExtractInt(raw, 'wait_min')) AS wait_min,
    JSONExtractString(raw, 'connector') AS connector,
    JSONExtractString(raw, 'comment') AS comment,
    JSONExtractString(raw, 'client') AS client,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'ts_ms'), 'Asia/Kolkata') AS created_at,
    JSONExtractString(raw, 'checkin_id') AS checkin_id,
    JSONExtractString(raw, 'source') AS source
FROM tarang.q_checkins;

CREATE TABLE IF NOT EXISTS tarang.station_status
(
    station_id         String,
    state              LowCardinality(String),  -- ok, busy, down, unknown
    last_status        LowCardinality(String),
    last_ms            Int64,
    last_wait_min      UInt16,
    reliability        UInt8,                   -- 0-100, time-decayed Bayesian average
    evidence           Float64,                 -- decayed number of working/broken reports
    expected_wait_min  Float64,                 -- decayed EWMA of reported waits, at last_ms
    down_since_ms      Int64,
    checkins           UInt32,
    distinct_reporters UInt32,
    version            Int64
)
ENGINE = ReplacingMergeTree(version)
ORDER BY station_id;

CREATE TABLE IF NOT EXISTS tarang.station_status_log
(
    station_id   String,
    state        LowCardinality(String),
    reliability  UInt8,
    checkin_time DateTime64(3, 'Asia/Kolkata'),  -- when the API accepted the check-in
    kafka_time   DateTime64(3, 'Asia/Kolkata')   -- when Flink's result reached Kafka (LogAppendTime)
)
ENGINE = MergeTree ORDER BY (kafka_time, station_id) TTL toDateTime(kafka_time) + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS tarang.q_station_status (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'community.station_status.v1',
    kafka_group_name = 'clickhouse-station-status', kafka_format = 'JSONAsString', kafka_flush_interval_ms = 500;

CREATE MATERIALIZED VIEW IF NOT EXISTS tarang.mv_station_status TO tarang.station_status AS
SELECT
    JSONExtractString(raw, 'station_id') AS station_id,
    JSONExtractString(raw, 'state') AS state,
    JSONExtractString(raw, 'last_status') AS last_status,
    JSONExtractInt(raw, 'last_ms') AS last_ms,
    toUInt16(JSONExtractInt(raw, 'last_wait_min')) AS last_wait_min,
    toUInt8(JSONExtractInt(raw, 'reliability')) AS reliability,
    JSONExtractFloat(raw, 'evidence') AS evidence,
    JSONExtractFloat(raw, 'expected_wait_min') AS expected_wait_min,
    JSONExtractInt(raw, 'down_since_ms') AS down_since_ms,
    toUInt32(JSONExtractInt(raw, 'checkins')) AS checkins,
    toUInt32(JSONExtractInt(raw, 'distinct_reporters')) AS distinct_reporters,
    JSONExtractInt(raw, 'version') AS version
FROM tarang.q_station_status;

CREATE MATERIALIZED VIEW IF NOT EXISTS tarang.mv_station_status_log TO tarang.station_status_log AS
SELECT
    JSONExtractString(raw, 'station_id') AS station_id,
    JSONExtractString(raw, 'state') AS state,
    toUInt8(JSONExtractInt(raw, 'reliability')) AS reliability,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'checkin_ts_ms'), 'Asia/Kolkata') AS checkin_time,
    toTimeZone(_timestamp_ms, 'Asia/Kolkata') AS kafka_time
FROM tarang.q_station_status;

CREATE TABLE IF NOT EXISTS tarang.community_alerts
(
    alert_id      String,
    type          LowCardinality(String),   -- PUBLIC_CHARGER_DOWN, PUBLIC_CHARGER_RECOVERED
    station_id    String,
    start_time    DateTime64(3, 'Asia/Kolkata'),
    detected_time DateTime64(3, 'Asia/Kolkata'),
    value         Float64,
    detail        String,
    lat           Float64,
    lon           Float64
)
ENGINE = ReplacingMergeTree ORDER BY (alert_id);

CREATE TABLE IF NOT EXISTS tarang.q_community_alerts (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'community.alerts.v1',
    kafka_group_name = 'clickhouse-community-alerts', kafka_format = 'JSONAsString', kafka_flush_interval_ms = 500;

CREATE MATERIALIZED VIEW IF NOT EXISTS tarang.mv_community_alerts TO tarang.community_alerts AS
SELECT
    JSONExtractString(raw, 'alert_id') AS alert_id,
    JSONExtractString(raw, 'type') AS type,
    JSONExtractString(raw, 'station_id') AS station_id,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'start_ms'), 'Asia/Kolkata') AS start_time,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'detected_ms'), 'Asia/Kolkata') AS detected_time,
    JSONExtractFloat(raw, 'value') AS value,
    JSONExtractString(raw, 'detail') AS detail,
    JSONExtractFloat(raw, 'lat') AS lat,
    JSONExtractFloat(raw, 'lon') AS lon
FROM tarang.q_community_alerts;

CREATE TABLE IF NOT EXISTS tarang.checkins_rejected
(
    checkin_id String,
    station_id String,
    client     String,
    ts         DateTime64(3, 'Asia/Kolkata'),
    reason     LowCardinality(String),      -- impossible_travel, burst
    detail     String
)
ENGINE = MergeTree ORDER BY ts TTL toDateTime(ts) + INTERVAL 30 DAY;

CREATE TABLE IF NOT EXISTS tarang.q_checkins_rejected (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'community.rejected.v1',
    kafka_group_name = 'clickhouse-checkins-rejected', kafka_format = 'JSONAsString', kafka_flush_interval_ms = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS tarang.mv_checkins_rejected TO tarang.checkins_rejected AS
SELECT
    JSONExtractString(raw, 'checkin_id') AS checkin_id,
    JSONExtractString(raw, 'station_id') AS station_id,
    JSONExtractString(raw, 'client') AS client,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'ts_ms'), 'Asia/Kolkata') AS ts,
    JSONExtractString(raw, 'reason') AS reason,
    JSONExtractString(raw, 'detail') AS detail
FROM tarang.q_checkins_rejected;

-- Every version of every public station (SCD type 2), maintained by tarang-chargers after each
-- refresh. valid_to = 2100-01-01 marks the open version; 'removed' rows mark disappearances.
CREATE TABLE IF NOT EXISTS tarang.public_chargers_history
(
    id           String,
    valid_from   DateTime64(3, 'Asia/Kolkata'),
    valid_to     DateTime64(3, 'Asia/Kolkata'),
    row_hash     UInt64,
    name         String,
    operator     String,
    lat          Float64,
    lon          Float64,
    state        LowCardinality(String),
    max_power_kw Float64,
    dc           UInt8,
    connectors   String,
    points       UInt16,
    change       LowCardinality(String),    -- added, changed, removed
    updated_at   DateTime64(3, 'Asia/Kolkata')
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (id, valid_from);
