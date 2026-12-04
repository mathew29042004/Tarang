package io.tarang.stream;

import java.io.Serializable;
import java.time.Duration;
import java.util.Map;

/** Job settings, read from environment variables so the same jar runs locally and on Kubernetes. */
public class Config implements Serializable {
    public String bootstrap = "kafka:9092";
    public String groupId = "tarang-stream";
    /** Watermark slack for meters, inverters and chargers. */
    public Duration telemetryOutOfOrder = Duration.ofSeconds(10);
    /** PMUs are GPS-synchronised and stream straight in, so their watermark can be tight. */
    public Duration phasorOutOfOrder = Duration.ofMillis(250);
    /** How long a closed minute still accepts late readings (and emits corrections). */
    public Duration allowedLateness = Duration.ofHours(2);
    /** Size of the windows the bypass detector compares (must match the simulator's -tamper-window). */
    public Duration tamperWindow = Duration.ofMinutes(3);
    public int tamperWarmupWindows = 3;
    public double underFrequencyHz = 49.90;
    public double overFrequencyHz = 50.05;
    public double sagPu = 0.90;
    public double outagePu = 0.05;
    public int frequencySamples = 5;
    public int reverseFlowReadings = 3;
    public Duration stuckCharging = Duration.ofMinutes(5);
    public boolean paimon = true;
    /** The public-charger check-in pipeline (community.* topics). */
    public boolean community = true;
    public String warehouse = "s3://tarang-lake/warehouse";
    public String s3Endpoint = "http://seaweedfs:8333";
    public String s3AccessKey = "tarang";
    public String s3SecretKey = "tarang-secret";
    public String startFrom = "committed"; // committed | earliest | latest

    public static Config fromEnv() {
        return fromMap(System.getenv());
    }

    public static Config fromMap(Map<String, String> env) {
        Config c = new Config();
        c.bootstrap = env.getOrDefault("KAFKA_BOOTSTRAP", c.bootstrap);
        c.groupId = env.getOrDefault("KAFKA_GROUP", c.groupId);
        c.telemetryOutOfOrder = dur(env, "TELEMETRY_OUT_OF_ORDER", c.telemetryOutOfOrder);
        c.phasorOutOfOrder = dur(env, "PHASOR_OUT_OF_ORDER", c.phasorOutOfOrder);
        c.allowedLateness = dur(env, "ALLOWED_LATENESS", c.allowedLateness);
        c.tamperWindow = dur(env, "TAMPER_WINDOW", c.tamperWindow);
        c.tamperWarmupWindows = Integer.parseInt(env.getOrDefault("TAMPER_WARMUP_WINDOWS", "" + c.tamperWarmupWindows));
        c.underFrequencyHz = Double.parseDouble(env.getOrDefault("UNDER_FREQUENCY_HZ", "" + c.underFrequencyHz));
        c.overFrequencyHz = Double.parseDouble(env.getOrDefault("OVER_FREQUENCY_HZ", "" + c.overFrequencyHz));
        c.frequencySamples = Integer.parseInt(env.getOrDefault("FREQUENCY_SAMPLES", "" + c.frequencySamples));
        c.reverseFlowReadings = Integer.parseInt(env.getOrDefault("REVERSE_FLOW_READINGS", "" + c.reverseFlowReadings));
        c.stuckCharging = dur(env, "STUCK_CHARGING", c.stuckCharging);
        c.paimon = Boolean.parseBoolean(env.getOrDefault("PAIMON_ENABLED", "true"));
        c.community = Boolean.parseBoolean(env.getOrDefault("COMMUNITY_ENABLED", "true"));
        c.warehouse = env.getOrDefault("PAIMON_WAREHOUSE", c.warehouse);
        c.s3Endpoint = env.getOrDefault("S3_ENDPOINT", c.s3Endpoint);
        c.s3AccessKey = env.getOrDefault("S3_ACCESS_KEY", c.s3AccessKey);
        c.s3SecretKey = env.getOrDefault("S3_SECRET_KEY", c.s3SecretKey);
        c.startFrom = env.getOrDefault("START_FROM", c.startFrom);
        return c;
    }

    /** Accepts "250ms", "10s", "3m", "2h" or ISO-8601 ("PT10S"). */
    static Duration dur(Map<String, String> env, String key, Duration def) {
        String v = env.get(key);
        if (v == null || v.isBlank()) return def;
        v = v.trim();
        if (v.startsWith("P")) return Duration.parse(v);
        if (v.endsWith("ms")) return Duration.ofMillis(Long.parseLong(v.substring(0, v.length() - 2)));
        long n = Long.parseLong(v.substring(0, v.length() - 1));
        return switch (v.charAt(v.length() - 1)) {
            case 's' -> Duration.ofSeconds(n);
            case 'm' -> Duration.ofMinutes(n);
            case 'h' -> Duration.ofHours(n);
            default -> throw new IllegalArgumentException(key + ": bad duration " + v);
        };
    }
}
