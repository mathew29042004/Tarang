package io.tarang.stream.io;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.google.protobuf.InvalidProtocolBufferException;
import io.tarang.stream.model.Asset;
import io.tarang.stream.model.Reading;
import io.tarang.telemetry.v1.Telemetry;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.metrics.Counter;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.function.Function;

/** Kafka (de)serialization for the job. */
public final class Serde {
    private Serde() {}

    static ObjectMapper mapper() {
        return new ObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
    }

    /** Protobuf {@link Telemetry} to {@link Reading}. Corrupt records are counted and skipped. */
    public static class TelemetryDeserializer implements KafkaRecordDeserializationSchema<Reading> {
        private transient Counter corrupt;

        @Override
        public void open(DeserializationSchema.InitializationContext ctx) {
            corrupt = ctx.getMetricGroup().counter("tarangCorruptRecords");
        }

        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> rec, Collector<Reading> out) throws IOException {
            Telemetry t;
            try {
                t = Telemetry.parseFrom(rec.value());
            } catch (InvalidProtocolBufferException e) {
                if (corrupt != null) corrupt.inc();
                return;
            }
            out.collect(toReading(t, rec.timestamp()));
        }

        @Override
        public TypeInformation<Reading> getProducedType() {
            return TypeInformation.of(Reading.class);
        }
    }

    public static Reading toReading(Telemetry t, long kafkaTimeMs) {
        Reading r = new Reading();
        r.deviceId = t.getDeviceId();
        r.seq = t.getSeq();
        r.eventTimeMs = t.getEventTimeMs();
        r.sentTimeMs = t.getSentTimeMs();
        r.kafkaTimeMs = kafkaTimeMs;
        r.substationId = t.getSubstationId();
        r.feederId = t.getFeederId();
        r.transformerId = t.getTransformerId();
        switch (t.getPayloadCase()) {
            case METER -> {
                var m = t.getMeter();
                r.kind = "METER";
                r.powerKw = m.getActivePowerKw();
                r.energyKwh = m.getEnergyImportKwh();
                r.exportKwh = m.getEnergyExportKwh();
                r.voltageV = m.getVoltageV();
                r.currentA = m.getCurrentA();
                r.coverOpen = m.getCoverOpen();
            }
            case INVERTER -> {
                var i = t.getInverter();
                r.kind = "INVERTER";
                r.powerKw = i.getAcPowerKw();
                r.energyKwh = i.getEnergyKwh();
                r.ratedKw = i.getRatedKw();
            }
            case CHARGER -> {
                var c = t.getCharger();
                r.kind = "CHARGER";
                r.powerKw = c.getPowerKw();
                r.energyKwh = c.getEnergyKwh();
                r.chargerState = c.getState().name().replace("CHARGER_STATE_", "");
                r.errorCode = c.getErrorCode();
                r.maxPowerKw = c.getMaxPowerKw();
                r.powerLimitKw = c.getPowerLimitKw();
            }
            case PHASOR -> {
                var p = t.getPhasor();
                r.kind = "PMU";
                r.frequencyHz = p.getFrequencyHz();
                r.voltagePu = p.getVoltagePu();
                r.rocofHzS = p.getRocofHzS();
            }
            default -> r.kind = "UNKNOWN";
        }
        return r;
    }

    /** JSON reference records ({@code entity_type} + one nested object) to {@link Asset}. */
    public static class AssetDeserializer implements KafkaRecordDeserializationSchema<Asset> {
        private transient ObjectMapper om;

        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> rec, Collector<Asset> out) throws IOException {
            if (rec.value() == null) return; // tombstone
            if (om == null) om = new ObjectMapper();
            JsonNode n = om.readTree(rec.value());
            Asset a = new Asset();
            a.entityType = n.path("entity_type").asText();
            a.id = n.path("id").asText();
            JsonNode b = switch (a.entityType) {
                case "substation" -> n.path("substation");
                case "transformer" -> n.path("transformer");
                default -> n.path("device");
            };
            a.kind = b.path("kind").asText(null);
            a.substationId = b.path("substation_id").asText(null);
            a.feederId = b.path("feeder_id").asText(null);
            a.transformerId = b.path("transformer_id").asText(null);
            a.name = b.path("name").asText(null);
            a.city = b.path("city").asText(null);
            a.lat = b.path("lat").asDouble();
            a.lon = b.path("lon").asDouble();
            a.netMetered = b.path("net_metered").asBoolean(false);
            a.meterClass = b.path("class").asText(null);
            a.siteType = b.path("site_type").asText(null);
            a.maxPowerKw = b.path("max_power_kw").asDouble();
            a.ratedKw = b.path("rated_kw").asDouble();
            a.nominalKv = b.path("nominal_kv").asDouble();
            a.kva = b.path("kva").asDouble();
            out.collect(a);
        }

        @Override
        public TypeInformation<Asset> getProducedType() {
            return TypeInformation.of(Asset.class);
        }
    }

    /** Any POJO to snake_case JSON. */
    public static class Json<T> implements SerializationSchema<T> {
        private transient ObjectMapper om;

        @Override
        public void open(SerializationSchema.InitializationContext ctx) {
            om = mapper();
        }

        @Override
        public byte[] serialize(T v) {
            try {
                if (om == null) om = mapper();
                return om.writeValueAsBytes(v);
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        }
    }

    /** A Kafka key taken from the record. */
    public static class Key<T> implements SerializationSchema<T> {
        public interface Fn<T> extends Function<T, String>, Serializable {}

        private final Fn<T> fn;

        public Key(Fn<T> fn) {
            this.fn = fn;
        }

        @Override
        public byte[] serialize(T v) {
            return fn.apply(v).getBytes(StandardCharsets.UTF_8);
        }
    }

    /** JSON check-ins from the API. Malformed records are counted and skipped. */
    public static class CheckinDeserializer implements KafkaRecordDeserializationSchema<io.tarang.stream.model.Community.Checkin> {
        private transient ObjectMapper om;
        private transient Counter corrupt;

        @Override
        public void open(DeserializationSchema.InitializationContext ctx) {
            corrupt = ctx.getMetricGroup().counter("tarangCorruptCheckins");
        }

        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> rec,
                                Collector<io.tarang.stream.model.Community.Checkin> out) throws IOException {
            if (rec.value() == null) return;
            if (om == null) {
                om = mapper().configure(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
            }
            io.tarang.stream.model.Community.Checkin c;
            try {
                c = om.readValue(rec.value(), io.tarang.stream.model.Community.Checkin.class);
            } catch (IOException e) {
                if (corrupt != null) corrupt.inc();
                return;
            }
            if (c.stationId == null || c.status == null || c.client == null || c.tsMs <= 0) {
                if (corrupt != null) corrupt.inc();
                return;
            }
            out.collect(c);
        }

        @Override
        public TypeInformation<io.tarang.stream.model.Community.Checkin> getProducedType() {
            return TypeInformation.of(io.tarang.stream.model.Community.Checkin.class);
        }
    }
}
