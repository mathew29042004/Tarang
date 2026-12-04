package io.tarang.stream;

import io.tarang.stream.io.Serde;
import io.tarang.stream.model.Asset;
import io.tarang.stream.model.GridEvent;
import io.tarang.stream.model.Outputs.ChargingLimit;
import io.tarang.stream.model.Outputs.EvSession;
import io.tarang.stream.model.Outputs.InverterWindow;
import io.tarang.stream.model.Outputs.LateReading;
import io.tarang.stream.model.Outputs.MeterWindow;
import io.tarang.stream.model.Outputs.PhasorSecond;
import io.tarang.stream.model.Outputs.TransformerMinute;
import io.tarang.stream.model.Reading;
import io.tarang.stream.ops.Aggregates;
import io.tarang.stream.ops.BypassDetector;
import io.tarang.stream.ops.CoalescingLateTrigger;
import io.tarang.stream.ops.DeviceStateFunction;
import io.tarang.stream.ops.EvSessionFunction;
import io.tarang.stream.ops.EventOps;
import io.tarang.stream.ops.GridPatterns;
import io.tarang.stream.ops.InverterPeerDetector;
import io.tarang.stream.ops.TransformerHealth;
import io.tarang.stream.ops.MeterRules;
import io.tarang.stream.ops.CheckinTrustFilter;
import io.tarang.stream.ops.StationHealthFunction;
import io.tarang.stream.model.Community.Checkin;
import io.tarang.stream.model.Community.StationStatus;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.table.api.bridge.java.StreamStatementSet;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

import java.time.Duration;
import java.time.ZoneId;

/**
 * The TARANG streaming job: one Flink job, several pipelines sharing the cleaned streams.
 *
 * <pre>
 * telemetry.raw.v1 ─► de-dupe + interval energy ─┬─► transformer 1-min windows ─► agg.transformer_1m.v1, Paimon
 *                                                ├─► EV session state machine ─► ev.sessions.v1, events
 *                                                ├─► meter rules (+ broadcast assets) ─► events
 *                                                │       └─► per-meter energy ─► peer bypass detector ─► events
 *                                                └─► Paimon bronze
 * grid.phasor.v1 ───► de-dupe ─┬─► CEP frequency / voltage rules ─► events
 *                              └─► 1-s windows ─► agg.phasor_1s.v1
 * events ─► episode suppression ─► enrichment (+ broadcast assets) ─► grid.events.v1, Paimon
 *
 * community.checkins.v1 ─► trust filter (keyed by client) ─► station health (keyed by station)
 *     ├─► community.station_status.v1   ├─► community.alerts.v1   └─► community.rejected.v1
 * </pre>
 *
 * Every stateful operator has a fixed uid so savepoints survive code changes.
 */
public class TarangJob {

    public static void main(String[] args) throws Exception {
        Config c = Config.fromEnv();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getConfig().setAutoWatermarkInterval(100);
        build(env, c);
        env.execute("tarang-stream");
    }

    static OffsetsInitializer offsets(Config c) {
        return switch (c.startFrom) {
            case "earliest" -> OffsetsInitializer.earliest();
            case "latest" -> OffsetsInitializer.latest();
            // Resume from the group's committed offsets; a brand-new group starts at the beginning.
            default -> OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST);
        };
    }

    static <T> KafkaSource<T> source(Config c, String topic, KafkaRecordDeserializationSchema<T> de, String suffix) {
        return KafkaSource.<T>builder()
                .setBootstrapServers(c.bootstrap)
                .setTopics(topic)
                .setGroupId(c.groupId + suffix)
                .setStartingOffsets(offsets(c))
                .setDeserializer(de)
                .setProperty("partition.discovery.interval.ms", "60000")
                .setProperty("commit.offsets.on.checkpoint", "true")
                .build();
    }

    static <T> KafkaSink<T> sink(Config c, String topic, Serde.Key.Fn<T> key) {
        return KafkaSink.<T>builder()
                .setBootstrapServers(c.bootstrap)
                .setRecordSerializer(KafkaRecordSerializationSchema.<T>builder()
                        .setTopic(topic)
                        .setKeySerializationSchema(new Serde.Key<>(key))
                        .setValueSerializationSchema(new Serde.Json<T>())
                        .build())
                // At-least-once keeps alerts sub-second (exactly-once would hold every record
                // until the next checkpoint). Every record has a deterministic key and every
                // consumer is idempotent on it, so a replay changes nothing downstream.
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setProperty("compression.type", "zstd")
                .setProperty("linger.ms", "5")
                .build();
    }

    /**
     * Reference data must neither hold back event time nor push it forward.
     *
     * <p>It carries a normal watermark (its Kafka timestamps) and goes idle after 5 s without
     * records, so the operators it joins follow the telemetry side alone. An earlier version
     * always reported {@code Long.MAX_VALUE}: harmless while telemetry flowed, but when telemetry
     * went quiet for longer than its idleness timeout (a 35 s bridge outage), Flink took the
     * joined operator's watermark from the reference side alone, jumped to infinity, and every
     * later reading was "late" for the windows downstream. See docs/INCIDENTS.md #6.
     */
    static WatermarkStrategy<Asset> referenceWatermarks() {
        return WatermarkStrategy.<Asset>forMonotonousTimestamps()
                .withTimestampAssigner((a, kafkaTs) -> kafkaTs)
                .withIdleness(Duration.ofSeconds(5));
    }

    public static void build(StreamExecutionEnvironment env, Config c) {
        // ---------------------------------------------------------------- sources
        DataStream<Reading> telemetry = env.fromSource(
                        source(c, "telemetry.raw.v1", new Serde.TelemetryDeserializer(), ""),
                        WatermarkStrategy.<Reading>forBoundedOutOfOrderness(c.telemetryOutOfOrder)
                                .withTimestampAssigner((r, ts) -> r.eventTimeMs)
                                .withIdleness(Duration.ofSeconds(30)),
                        "telemetry.raw.v1")
                .uid("src-telemetry");
        DataStream<Reading> phasor = env.fromSource(
                        source(c, "grid.phasor.v1", new Serde.TelemetryDeserializer(), "-phasor"),
                        WatermarkStrategy.<Reading>forBoundedOutOfOrderness(c.phasorOutOfOrder)
                                .withTimestampAssigner((r, ts) -> r.eventTimeMs)
                                .withIdleness(Duration.ofSeconds(5)),
                        "grid.phasor.v1")
                .uid("src-phasor");
        DataStream<Asset> assets = env.fromSource(
                        KafkaSource.<Asset>builder()
                                .setBootstrapServers(c.bootstrap)
                                .setTopics("reference.assets.v1")
                                .setGroupId(c.groupId + "-reference")
                                // Broadcast state is checkpointed, but always re-reading the
                                // compacted topic keeps it complete after a cold start too.
                                .setStartingOffsets(OffsetsInitializer.earliest())
                                .setDeserializer(new Serde.AssetDeserializer())
                                .build(),
                        referenceWatermarks(), "reference.assets.v1")
                .uid("src-reference")
                .setParallelism(1);
        BroadcastStream<Asset> assetBc = assets.broadcast(MeterRules.ASSETS);

        // ---------------------------------------------------------------- clean
        SingleOutputStreamOperator<Reading> clean = telemetry
                .keyBy(r -> r.deviceId)
                .process(new DeviceStateFunction())
                .uid("device-state").name("de-dupe + interval energy");
        SingleOutputStreamOperator<Reading> cleanPmu = phasor
                .keyBy(r -> r.deviceId)
                .process(new DeviceStateFunction())
                .uid("pmu-state").name("de-dupe PMU");

        // ---------------------------------------------------------------- transformer minutes
        OutputTag<Reading> tooLate = new OutputTag<>("too-late") {};
        SingleOutputStreamOperator<TransformerMinute> minutes = clean
                .filter(r -> r.isMeter() || r.isInverter() || r.isCharger()).name("meters + inverters + chargers")
                .keyBy(r -> r.transformerId)
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
                .trigger(new CoalescingLateTrigger(2_000))
                .allowedLateness(c.allowedLateness)
                .sideOutputLateData(tooLate)
                .aggregate(new Aggregates.MinuteAgg(), new Aggregates.MinuteWindow())
                .uid("transformer-minute").name("transformer 1-min balance");
        minutes.sinkTo(sink(c, "agg.transformer_1m.v1", m -> m.transformerId + "|" + m.windowStartMs))
                .uid("sink-transformer-minute").name("kafka: agg.transformer_1m.v1");

        DataStream<LateReading> late = minutes.getSideOutput(tooLate).map(r -> {
            LateReading l = new LateReading();
            l.deviceId = r.deviceId;
            l.transformerId = r.transformerId;
            l.seq = r.seq;
            l.eventTimeMs = r.eventTimeMs;
            l.kafkaTimeMs = r.kafkaTimeMs;
            l.lateByMs = System.currentTimeMillis() - r.eventTimeMs;
            return l;
        }).uid("late-map").name("too late to correct");
        late.sinkTo(sink(c, "telemetry.late.v1", l -> l.deviceId)).uid("sink-late").name("kafka: telemetry.late.v1");

        // ---------------------------------------------------------------- PMU seconds + grid CEP
        SingleOutputStreamOperator<PhasorSecond> seconds = cleanPmu
                .keyBy(r -> r.substationId)
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(1)))
                .aggregate(new Aggregates.PhasorAgg(), new Aggregates.PhasorWindow())
                .uid("phasor-second").name("PMU 1-s summary");
        seconds.sinkTo(sink(c, "agg.phasor_1s.v1", p -> p.substationId))
                .uid("sink-phasor-second").name("kafka: agg.phasor_1s.v1");

        DataStream<GridEvent> gridEvents = GridPatterns.detect(cleanPmu.keyBy(r -> r.substationId), c);

        // ---------------------------------------------------------------- EV chargers
        SingleOutputStreamOperator<EvSession> sessions = clean
                .filter(Reading::isCharger).name("chargers")
                .keyBy(r -> r.deviceId)
                .process(new EvSessionFunction(c.stuckCharging.toMillis()))
                .uid("ev-sessions").name("EV session state machine");
        sessions.sinkTo(sink(c, "ev.sessions.v1", s -> s.sessionId)).uid("sink-ev-sessions").name("kafka: ev.sessions.v1");
        DataStream<GridEvent> evEvents = sessions.getSideOutput(EvSessionFunction.EVENTS);

        // ---------------------------------------------------------------- meters: tamper rules
        SingleOutputStreamOperator<GridEvent> meterEvents = clean
                .filter(Reading::isMeter).name("meters")
                .keyBy(r -> r.deviceId)
                .connect(assetBc)
                .process(new MeterRules(c.reverseFlowReadings))
                .uid("meter-rules").name("tamper rules (+ assets)");

        DataStream<GridEvent> bypassEvents = meterEvents.getSideOutput(MeterRules.BYPASS_CANDIDATES)
                .keyBy(r -> r.deviceId)
                .window(TumblingEventTimeWindows.of(c.tamperWindow))
                .aggregate(new Aggregates.MeterEnergyAgg(), new Aggregates.MeterEnergyWindow())
                .uid("meter-energy").name("meter energy per tamper window")
                .keyBy((MeterWindow w) -> w.transformerId)
                .window(TumblingEventTimeWindows.of(c.tamperWindow))
                .process(new BypassDetector(c.tamperWarmupWindows))
                .uid("bypass-detector").name("peer bypass detector");

        // ---------------------------------------------------------------- transformer health + smart charging
        SingleOutputStreamOperator<GridEvent> dtEvents = minutes
                .keyBy(m -> m.transformerId)
                .connect(assetBc)
                .process(new TransformerHealth())
                .uid("transformer-health").name("transformer health + smart charging (+ assets)");
        DataStream<ChargingLimit> limits = dtEvents.getSideOutput(TransformerHealth.CONTROL);
        limits.sinkTo(sink(c, "control.charging_limits.v1", l -> l.transformerId))
                .uid("sink-charging-limits").name("kafka: control.charging_limits.v1");

        // ---------------------------------------------------------------- rooftop solar: peer comparison
        DataStream<GridEvent> inverterEvents = clean
                .filter(Reading::isInverter).name("inverters")
                .keyBy(r -> r.deviceId)
                .window(TumblingEventTimeWindows.of(c.tamperWindow))
                .aggregate(new Aggregates.InverterEnergyAgg(), new Aggregates.InverterEnergyWindow())
                .uid("inverter-energy").name("inverter energy per window")
                .keyBy((InverterWindow w) -> w.substationId)
                .window(TumblingEventTimeWindows.of(c.tamperWindow))
                .process(new InverterPeerDetector())
                .uid("inverter-peers").name("inverter peer comparison");

        // ---------------------------------------------------------------- events
        DataStream<GridEvent> events = gridEvents.union(evEvents, meterEvents, bypassEvents, dtEvents, inverterEvents)
                .keyBy(GridEvent::suppressionKey)
                .process(new EventOps.EpisodeSuppressor())
                .uid("episode-suppressor").name("one event per episode")
                .connect(assetBc)
                .process(new EventOps.Enricher())
                .uid("event-enricher").name("enrich (+ assets)");
        events.sinkTo(sink(c, "grid.events.v1", e -> e.eventId)).uid("sink-events").name("kafka: grid.events.v1");

        // ---------------------------------------------------------------- public chargers: check-ins
        if (c.community) {
            community(env, c);
        }

        // ---------------------------------------------------------------- lakehouse
        if (c.paimon) {
            lake(env, c, clean.union(cleanPmu), minutes, sessions, events);
        }
    }

    /**
     * Real drivers' check-ins at real public chargers. Independent of the simulated grid: its own
     * source, operators and sinks, so a problem in one never stalls the other's watermarks.
     */
    static void community(StreamExecutionEnvironment env, Config c) {
        DataStream<Checkin> checkins = env.fromSource(
                        source(c, "community.checkins.v1", new Serde.CheckinDeserializer(), "-community"),
                        WatermarkStrategy.<Checkin>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                                .withTimestampAssigner((x, ts) -> x.tsMs)
                                .withIdleness(Duration.ofSeconds(10)),
                        "community.checkins.v1")
                .uid("src-checkins");
        SingleOutputStreamOperator<Checkin> trusted = checkins
                .keyBy(x -> x.client)
                .process(new CheckinTrustFilter())
                .uid("checkin-trust").name("trust filter (impossible travel, bursts)");
        trusted.getSideOutput(CheckinTrustFilter.REJECTED)
                .sinkTo(sink(c, "community.rejected.v1", x -> x.checkinId))
                .uid("sink-rejected").name("kafka: community.rejected.v1");
        SingleOutputStreamOperator<StationStatus> status = trusted
                .keyBy(x -> x.stationId)
                .process(new StationHealthFunction())
                .uid("station-health").name("station health (decayed reliability, wait, outages)");
        status.sinkTo(sink(c, "community.station_status.v1", x -> x.stationId))
                .uid("sink-station-status").name("kafka: community.station_status.v1");
        status.getSideOutput(StationHealthFunction.ALERTS)
                .sinkTo(sink(c, "community.alerts.v1", x -> x.alertId))
                .uid("sink-community-alerts").name("kafka: community.alerts.v1");
    }

    /** Paimon tables on S3, written by the same job (commits on every checkpoint: exactly-once). */
    static void lake(StreamExecutionEnvironment env, Config c, DataStream<Reading> readings,
                     DataStream<TransformerMinute> minutes, DataStream<EvSession> sessions, DataStream<GridEvent> events) {
        StreamTableEnvironment t = StreamTableEnvironment.create(env);
        t.getConfig().setLocalTimeZone(ZoneId.of("Asia/Kolkata"));
        // Give the Table API's operators (the Paimon writers and committers) stable uids. Without
        // this Flink hashes them by their position in the graph, so adding any new pipeline to the
        // job (a new source shifts every position) made the savepoint unrestorable for them
        // (docs/INCIDENTS.md #13).
        t.getConfig().set("table.exec.uid.generation", "ALWAYS");
        t.executeSql(Lake.catalogDdl(c));
        for (String ddl : Lake.TABLES) t.executeSql(ddl);

        t.createTemporaryView("v_readings", readings);
        t.createTemporaryView("v_minutes", minutes);
        t.createTemporaryView("v_sessions", sessions);
        t.createTemporaryView("v_events", events);

        StreamStatementSet set = t.createStatementSet();
        set.addInsertSql("""
                INSERT INTO lake.tarang.bronze_readings
                SELECT DATE_FORMAT(TO_TIMESTAMP_LTZ(eventTimeMs, 3), 'yyyy-MM-dd'), deviceId, kind, seq,
                       TO_TIMESTAMP_LTZ(eventTimeMs, 3), TO_TIMESTAMP_LTZ(kafkaTimeMs, 3),
                       substationId, feederId, transformerId, powerKw, energyKwh, exportKwh, intervalKwh,
                       intervalExportKwh, voltageV, coverOpen, chargerState, frequencyHz, voltagePu
                FROM v_readings""");
        set.addInsertSql("""
                INSERT INTO lake.tarang.silver_transformer_1m
                SELECT DATE_FORMAT(TO_TIMESTAMP_LTZ(windowStartMs, 3), 'yyyy-MM-dd'), transformerId, feederId,
                       substationId, TO_TIMESTAMP_LTZ(windowStartMs, 3), importKwh, exportKwh, solarKwh, grossLoadKw,
                       meterReadings, inverterReadings, revision, emittedMs
                FROM v_minutes""");
        set.addInsertSql("""
                INSERT INTO lake.tarang.silver_ev_sessions
                SELECT DATE_FORMAT(TO_TIMESTAMP_LTZ(startMs, 3), 'yyyy-MM-dd'), sessionId, chargerId, substationId,
                       TO_TIMESTAMP_LTZ(startMs, 3), TO_TIMESTAMP_LTZ(endMs, 3), energyKwh, peakKw, endState
                FROM v_sessions""");
        set.addInsertSql("""
                INSERT INTO lake.tarang.gold_grid_events
                SELECT DATE_FORMAT(TO_TIMESTAMP_LTZ(startMs, 3), 'yyyy-MM-dd'), eventId, type, severity, entityType,
                       entityId, substationId, TO_TIMESTAMP_LTZ(startMs, 3), TO_TIMESTAMP_LTZ(detectedMs, 3), `value`, detail
                FROM v_events""");
        set.attachAsDataStream();
    }
}
