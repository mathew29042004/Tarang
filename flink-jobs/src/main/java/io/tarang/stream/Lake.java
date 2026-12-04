package io.tarang.stream;

import java.util.List;

/** Paimon catalog and table definitions, shared by the streaming job and the reconciliation job. */
public final class Lake {
    private Lake() {}

    public static String catalogDdl(Config c) {
        return String.format("""
                CREATE CATALOG lake WITH (
                  'type' = 'paimon',
                  'warehouse' = '%s',
                  's3.endpoint' = '%s',
                  's3.access-key' = '%s',
                  's3.secret-key' = '%s',
                  's3.path.style.access' = 'true'
                )""", c.warehouse, c.s3Endpoint, c.s3AccessKey, c.s3SecretKey);
    }

    /** Snapshots expire after 2 h locally (the cloud values file raises this). */
    private static final String COMMON = """
            'file.format' = 'parquet',
            'snapshot.time-retained' = '2 h',
            'snapshot.num-retained.min' = '5'""";

    public static final List<String> TABLES = List.of(
            "CREATE DATABASE IF NOT EXISTS lake.tarang",
            // Bronze: every de-duplicated reading. Append-only, bucket-unaware (no shuffle on write).
            """
            CREATE TABLE IF NOT EXISTS lake.tarang.bronze_readings (
              dt STRING, device_id STRING, kind STRING, seq BIGINT,
              event_time TIMESTAMP_LTZ(3), kafka_time TIMESTAMP_LTZ(3),
              substation_id STRING, feeder_id STRING, transformer_id STRING,
              power_kw DOUBLE, energy_kwh DOUBLE, export_kwh DOUBLE, interval_kwh DOUBLE, interval_export_kwh DOUBLE,
              voltage_v DOUBLE, cover_open BOOLEAN, charger_state STRING, frequency_hz DOUBLE, voltage_pu DOUBLE
            ) PARTITIONED BY (dt) WITH (
              'bucket' = '-1',
            """ + COMMON + ")",
            // Silver: one row per transformer-minute. Late corrections are re-emitted rows; the primary
            // key plus sequence.field keeps the most recently emitted one, also across replays.
            """
            CREATE TABLE IF NOT EXISTS lake.tarang.silver_transformer_1m (
              dt STRING, transformer_id STRING, feeder_id STRING, substation_id STRING,
              window_start TIMESTAMP_LTZ(3), import_kwh DOUBLE, export_kwh DOUBLE, solar_kwh DOUBLE,
              gross_load_kw DOUBLE, meter_readings BIGINT, inverter_readings BIGINT, revision INT, emitted_ms BIGINT,
              PRIMARY KEY (dt, transformer_id, window_start) NOT ENFORCED
            ) PARTITIONED BY (dt) WITH (
              'bucket' = '2',
              'merge-engine' = 'deduplicate',
              'sequence.field' = 'emitted_ms',
            """ + COMMON + ")",
            """
            CREATE TABLE IF NOT EXISTS lake.tarang.silver_ev_sessions (
              dt STRING, session_id STRING, charger_id STRING, substation_id STRING,
              start_time TIMESTAMP_LTZ(3), end_time TIMESTAMP_LTZ(3), energy_kwh DOUBLE, peak_kw DOUBLE, end_state STRING,
              PRIMARY KEY (dt, session_id) NOT ENFORCED
            ) PARTITIONED BY (dt) WITH (
              'bucket' = '1',
            """ + COMMON + ")",
            """
            CREATE TABLE IF NOT EXISTS lake.tarang.gold_grid_events (
              dt STRING, event_id STRING, type STRING, severity STRING, entity_type STRING, entity_id STRING,
              substation_id STRING, start_time TIMESTAMP_LTZ(3), detected_time TIMESTAMP_LTZ(3),
              `value` DOUBLE, detail STRING,
              PRIMARY KEY (dt, event_id) NOT ENFORCED
            ) PARTITIONED BY (dt) WITH (
              'bucket' = '1',
            """ + COMMON + ")"
    );
}
