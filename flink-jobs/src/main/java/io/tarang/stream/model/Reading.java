package io.tarang.stream.model;

/**
 * One device reading, flattened from the Protobuf envelope into a Flink POJO
 * (public fields, no-arg constructor), so Flink uses its own fast POJO
 * serializer rather than falling back to Kryo.
 *
 * <p>Fields that do not apply to a device kind keep their zero value.
 */
public class Reading {
    public String deviceId;
    public String kind;            // METER, INVERTER, CHARGER, PMU
    public long seq;
    public long eventTimeMs;       // device clock
    public long sentTimeMs;        // gateway publish time
    public long kafkaTimeMs;       // Kafka record timestamp (bridge ack)
    public String substationId;
    public String feederId;
    public String transformerId;

    // Meter / inverter / charger
    public double powerKw;         // meter: net import (+) / export (-); inverter: AC output; charger: power
    public double energyKwh;       // meter: import register; inverter: generation; charger: connector meter
    public double exportKwh;       // meter: export register
    public double voltageV;
    public double currentA;
    public boolean coverOpen;
    public double ratedKw;
    public String chargerState;
    public String errorCode;
    public double maxPowerKw;
    public double powerLimitKw;    // charger: smart-charging cap in force (0 = none)

    // PMU
    public double frequencyHz;
    public double voltagePu;
    public double rocofHzS;

    // Derived by DeviceStateFunction: energy since the previous reading.
    public double intervalKwh;
    public double intervalExportKwh;

    public Reading() {}

    public boolean isMeter() { return "METER".equals(kind); }
    public boolean isInverter() { return "INVERTER".equals(kind); }
    public boolean isCharger() { return "CHARGER".equals(kind); }
    public boolean isPmu() { return "PMU".equals(kind); }

    @Override
    public String toString() {
        return kind + " " + deviceId + "#" + seq + "@" + eventTimeMs;
    }
}
