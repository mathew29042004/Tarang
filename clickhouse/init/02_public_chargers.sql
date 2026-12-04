-- Public EV charging stations (OpenStreetMap, optionally Open Charge Map), loaded by tarang-chargers.
-- Station metadata only: operators do not publish live occupancy openly in India.
CREATE TABLE IF NOT EXISTS tarang.public_chargers
(
    id               String,
    source           LowCardinality(String),
    name             String,
    operator         String,
    lat              Float64,
    lon              Float64,
    state            LowCardinality(String),
    address          String,
    connectors       String,          -- JSON array of {type, power_kw, count}
    max_power_kw     Float64,
    points           UInt16,
    dc               UInt8,
    vehicles         String,
    battery_swapping UInt8,
    access           String,
    fee              String,
    opening_hours    String,
    payment          String,
    phone            String,
    website          String,
    status           String,
    last_verified    String,
    updated_at       DateTime64(3, 'Asia/Kolkata')
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY id;

-- The Open Charge Map id merged into an OpenStreetMap station by conflation (empty otherwise).
ALTER TABLE tarang.public_chargers ADD COLUMN IF NOT EXISTS matched_id String DEFAULT '';

CREATE TABLE IF NOT EXISTS tarang.public_charger_runs
(
    run_at   DateTime64(3, 'Asia/Kolkata'),
    source   LowCardinality(String),
    scope    String,
    stations UInt32,
    error    String
)
ENGINE = MergeTree ORDER BY run_at TTL toDateTime(run_at) + INTERVAL 90 DAY;

-- Driver check-ins: the honest way to get live status when operators do not publish it.
CREATE TABLE IF NOT EXISTS tarang.charger_checkins
(
    station_id String,
    status     LowCardinality(String),  -- working, broken, busy, waiting
    wait_min   UInt16,
    connector  String,
    comment    String,
    client     String,                  -- salted hash of the client, for rate limiting only
    created_at DateTime64(3, 'Asia/Kolkata')
)
ENGINE = MergeTree ORDER BY (station_id, created_at) TTL toDateTime(created_at) + INTERVAL 365 DAY;

-- Things within walking distance of each charger, from the same OpenStreetMap extract.
CREATE TABLE IF NOT EXISTS tarang.charger_nearby
(
    station_id String,
    category   LowCardinality(String),  -- food, toilets, atm, fuel, pharmacy, hotel, shop
    name       String,
    distance_m UInt16,
    updated_at DateTime64(3, 'Asia/Kolkata')
)
ENGINE = ReplacingMergeTree(updated_at) ORDER BY (station_id, category, name);

-- Distance from each 0.1-degree cell of South India to the nearest DC fast charger.
CREATE TABLE IF NOT EXISTS tarang.charging_deserts
(
    lat        Float64,
    lon        Float64,
    state      LowCardinality(String),
    km_to_dc   Float64,
    km_to_any  Float64,
    updated_at DateTime64(3, 'Asia/Kolkata')
)
ENGINE = ReplacingMergeTree(updated_at) ORDER BY (lat, lon);
