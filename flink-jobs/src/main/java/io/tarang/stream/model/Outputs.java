package io.tarang.stream.model;

/** Smaller output records. All are Flink POJOs. */
public final class Outputs {
    private Outputs() {}

    /** One transformer, one event-time minute. Re-emitted with a higher revision when late data arrives. */
    public static class TransformerMinute {
        public String transformerId;
        public String feederId;
        public String substationId;
        public long windowStartMs;
        public double importKwh;
        public double exportKwh;
        public double solarKwh;
        public double importKw;       // average over the minute
        public double exportKw;
        public double solarKw;
        public double grossLoadKw;    // import - export + solar: what consumers actually used
        public long meterReadings;
        public long inverterReadings;
        public double minVoltageV;
        public double maxVoltageV;
        public long lowVoltageReadings;   // meter readings below 230 V - 6% (216.2 V)
        public long highVoltageReadings;  // meter readings above 230 V + 6% (243.8 V)
        public double evKwh;              // energy into EV chargers behind the transformer
        public double evKw;
        public long chargerReadings;
        public int revision;          // 0 = on time, 1.. = corrected by late data
        public long emittedMs;
        public long maxEventTimeMs;

        public TransformerMinute() {}
    }

    /**
     * A smart-charging command: cap every charger behind one transformer at {@code limitKw}
     * until {@code untilMs} (OCPP SetChargingProfile, simplified). limitKw = 0 releases the cap.
     */
    public static class ChargingLimit {
        public String transformerId;
        public String substationId;
        public double limitKw;
        public long untilMs;
        public double loadingPct;
        public int chargers;
        public String reason;
        public long issuedMs;

        public ChargingLimit() {}
    }

    /** One inverter's generation in one window (input to the peer comparison). */
    public static class InverterWindow {
        public String inverterId;
        public String substationId;
        public long windowStartMs;
        public double kwh;
        public double ratedKw;
        public long readings;

        public InverterWindow() {}
    }

    /** One substation, one second of PMU samples. */
    public static class PhasorSecond {
        public String substationId;
        public long windowStartMs;
        public double freqMin;
        public double freqMax;
        public double freqAvg;
        public double voltagePuMin;
        public double voltagePuAvg;
        public double rocofMaxAbs;
        public long samples;

        public PhasorSecond() {}
    }

    /** A completed EV charging session. */
    public static class EvSession {
        public String sessionId;
        public String chargerId;
        public String substationId;
        public String transformerId;
        public long startMs;
        public long endMs;
        public double energyKwh;
        public double peakKw;
        public double maxPowerKw;
        public String endState;

        public EvSession() {}
    }

    /** One meter's energy in one tamper window (input to the peer comparison). */
    public static class MeterWindow {
        public String meterId;
        public String transformerId;
        public String substationId;
        public long windowStartMs;
        public double kwh;
        public double exportKwh;
        public long readings;

        public MeterWindow() {}
    }

    /** A reading that arrived after its window had been finalised. */
    public static class LateReading {
        public String deviceId;
        public String transformerId;
        public long seq;
        public long eventTimeMs;
        public long kafkaTimeMs;
        public long lateByMs;

        public LateReading() {}
    }
}
