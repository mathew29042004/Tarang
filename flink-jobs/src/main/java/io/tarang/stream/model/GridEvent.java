package io.tarang.stream.model;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * Something an operator should know about: a grid excursion, a faulty
 * charger, a tampered meter.
 *
 * <p>{@code eventId} is derived from (type, entity, episode start), so a replay
 * of the same input produces the same id. Kafka delivery is at-least-once and
 * every consumer de-duplicates on it.
 */
public class GridEvent {
    public String eventId;
    public String type;
    public String severity;        // critical, major, minor
    public String entityType;      // substation, meter, charger, transformer
    public String entityId;
    public String substationId;
    public String transformerId;
    public long startMs;           // event time of the first reading in the episode
    public long triggerMs;         // event time of the reading that completed detection
    public long detectedMs;        // wall clock when Flink emitted it
    public double value;           // the measurement that tripped the rule
    public String detail;

    // Filled in from reference data.
    public String substationName;
    public String city;
    public double lat;
    public double lon;

    public GridEvent() {}

    public static GridEvent of(String type, String severity, String entityType, String entityId,
                               String substationId, long startMs, long triggerMs, double value, String detail) {
        GridEvent e = new GridEvent();
        e.type = type;
        e.severity = severity;
        e.entityType = entityType;
        e.entityId = entityId;
        e.substationId = substationId;
        e.startMs = startMs;
        e.triggerMs = triggerMs;
        e.value = value;
        e.detail = detail;
        e.detectedMs = System.currentTimeMillis();
        e.eventId = id(type, entityId, startMs);
        return e;
    }

    public static String id(String type, String entityId, long startMs) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] h = md.digest((type + "|" + entityId + "|" + startMs).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(h, 0, 12);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public String suppressionKey() {
        return type + "|" + entityId;
    }

    @Override
    public String toString() {
        return type + " " + entityId + " @" + startMs;
    }
}
