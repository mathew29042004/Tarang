package io.tarang.stream.ops;

import io.tarang.stream.model.Outputs.MeterWindow;
import io.tarang.stream.model.Outputs.PhasorSecond;
import io.tarang.stream.model.Outputs.TransformerMinute;
import io.tarang.stream.model.Reading;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/** Window aggregations. Accumulators are POJOs, so no Kryo on the hot path. */
public final class Aggregates {
    private Aggregates() {}

    // ------------------------------------------------------------ transformer minute

    /** Statutory low-voltage band in India: 230 V +/- 6%. */
    public static final double V_LOW = 230 * 0.94;
    public static final double V_HIGH = 230 * 1.06;

    public static class MinuteAcc {
        public String feederId;
        public String substationId;
        public double importKwh;
        public double exportKwh;
        public double solarKwh;
        public long meterReadings;
        public long inverterReadings;
        public double minVoltageV = Double.MAX_VALUE;
        public double maxVoltageV;
        public long lowVoltage;
        public long highVoltage;
        public double evKwh;
        public long chargerReadings;
        public long maxEventTimeMs;

        public MinuteAcc() {}
    }

    public static class MinuteAgg implements AggregateFunction<Reading, MinuteAcc, MinuteAcc> {
        @Override
        public MinuteAcc createAccumulator() {
            return new MinuteAcc();
        }

        @Override
        public MinuteAcc add(Reading r, MinuteAcc a) {
            a.feederId = r.feederId;
            a.substationId = r.substationId;
            if (r.isMeter()) {
                a.importKwh += r.intervalKwh;
                a.exportKwh += r.intervalExportKwh;
                a.meterReadings++;
                if (r.voltageV > 0) {
                    a.minVoltageV = Math.min(a.minVoltageV, r.voltageV);
                    a.maxVoltageV = Math.max(a.maxVoltageV, r.voltageV);
                    if (r.voltageV < V_LOW) a.lowVoltage++;
                    if (r.voltageV > V_HIGH) a.highVoltage++;
                }
            } else if (r.isInverter()) {
                a.solarKwh += r.intervalKwh;
                a.inverterReadings++;
            } else if (r.isCharger()) {
                a.evKwh += r.intervalKwh;
                a.chargerReadings++;
            }
            a.maxEventTimeMs = Math.max(a.maxEventTimeMs, r.eventTimeMs);
            return a;
        }

        @Override
        public MinuteAcc getResult(MinuteAcc a) {
            return a;
        }

        @Override
        public MinuteAcc merge(MinuteAcc a, MinuteAcc b) {
            a.importKwh += b.importKwh;
            a.exportKwh += b.exportKwh;
            a.solarKwh += b.solarKwh;
            a.meterReadings += b.meterReadings;
            a.inverterReadings += b.inverterReadings;
            a.minVoltageV = Math.min(a.minVoltageV, b.minVoltageV);
            a.maxVoltageV = Math.max(a.maxVoltageV, b.maxVoltageV);
            a.lowVoltage += b.lowVoltage;
            a.highVoltage += b.highVoltage;
            a.evKwh += b.evKwh;
            a.chargerReadings += b.chargerReadings;
            a.maxEventTimeMs = Math.max(a.maxEventTimeMs, b.maxEventTimeMs);
            if (a.feederId == null) a.feederId = b.feederId;
            if (a.substationId == null) a.substationId = b.substationId;
            return a;
        }
    }

    /** Adds the window key and a revision number (0 on time, then 1, 2, ... per late correction). */
    public static class MinuteWindow extends ProcessWindowFunction<MinuteAcc, TransformerMinute, String, TimeWindow> {
        private final ValueStateDescriptor<Integer> revDesc = new ValueStateDescriptor<>("revision", Integer.class);
        private transient Counter corrections;

        @Override
        public void open(OpenContext ctx) {
            corrections = getRuntimeContext().getMetricGroup().counter("tarangLateCorrections");
        }

        @Override
        public void process(String transformerId, Context ctx, Iterable<MinuteAcc> in, Collector<TransformerMinute> out) throws Exception {
            MinuteAcc a = in.iterator().next();
            ValueState<Integer> rev = ctx.windowState().getState(revDesc);
            int revision = rev.value() == null ? 0 : rev.value() + 1;
            rev.update(revision);
            if (revision > 0) corrections.inc();

            double perHour = 3_600_000.0 / (ctx.window().getEnd() - ctx.window().getStart());
            TransformerMinute m = new TransformerMinute();
            m.transformerId = transformerId;
            m.feederId = a.feederId;
            m.substationId = a.substationId;
            m.windowStartMs = ctx.window().getStart();
            m.importKwh = a.importKwh;
            m.exportKwh = a.exportKwh;
            m.solarKwh = a.solarKwh;
            m.importKw = a.importKwh * perHour;
            m.exportKw = a.exportKwh * perHour;
            m.solarKw = a.solarKwh * perHour;
            m.grossLoadKw = (a.importKwh - a.exportKwh + a.solarKwh) * perHour;
            m.meterReadings = a.meterReadings;
            m.inverterReadings = a.inverterReadings;
            m.minVoltageV = a.minVoltageV == Double.MAX_VALUE ? 0 : a.minVoltageV;
            m.maxVoltageV = a.maxVoltageV;
            m.lowVoltageReadings = a.lowVoltage;
            m.highVoltageReadings = a.highVoltage;
            m.evKwh = a.evKwh;
            m.evKw = a.evKwh * perHour;
            m.chargerReadings = a.chargerReadings;
            m.revision = revision;
            m.emittedMs = System.currentTimeMillis();
            m.maxEventTimeMs = a.maxEventTimeMs;
            out.collect(m);
        }

        @Override
        public void clear(Context ctx) throws Exception {
            ctx.windowState().getState(revDesc).clear();
        }
    }

    // ------------------------------------------------------------ PMU second

    public static class PhasorAcc {
        public double fMin = Double.MAX_VALUE;
        public double fMax = -Double.MAX_VALUE;
        public double fSum;
        public double vMin = Double.MAX_VALUE;
        public double vSum;
        public double rocofMaxAbs;
        public long n;

        public PhasorAcc() {}
    }

    public static class PhasorAgg implements AggregateFunction<Reading, PhasorAcc, PhasorAcc> {
        @Override
        public PhasorAcc createAccumulator() {
            return new PhasorAcc();
        }

        @Override
        public PhasorAcc add(Reading r, PhasorAcc a) {
            a.fMin = Math.min(a.fMin, r.frequencyHz);
            a.fMax = Math.max(a.fMax, r.frequencyHz);
            a.fSum += r.frequencyHz;
            a.vMin = Math.min(a.vMin, r.voltagePu);
            a.vSum += r.voltagePu;
            a.rocofMaxAbs = Math.max(a.rocofMaxAbs, Math.abs(r.rocofHzS));
            a.n++;
            return a;
        }

        @Override
        public PhasorAcc getResult(PhasorAcc a) {
            return a;
        }

        @Override
        public PhasorAcc merge(PhasorAcc a, PhasorAcc b) {
            a.fMin = Math.min(a.fMin, b.fMin);
            a.fMax = Math.max(a.fMax, b.fMax);
            a.fSum += b.fSum;
            a.vMin = Math.min(a.vMin, b.vMin);
            a.vSum += b.vSum;
            a.rocofMaxAbs = Math.max(a.rocofMaxAbs, b.rocofMaxAbs);
            a.n += b.n;
            return a;
        }
    }

    public static class PhasorWindow extends ProcessWindowFunction<PhasorAcc, PhasorSecond, String, TimeWindow> {
        @Override
        public void process(String sub, Context ctx, Iterable<PhasorAcc> in, Collector<PhasorSecond> out) {
            PhasorAcc a = in.iterator().next();
            PhasorSecond p = new PhasorSecond();
            p.substationId = sub;
            p.windowStartMs = ctx.window().getStart();
            p.freqMin = a.fMin;
            p.freqMax = a.fMax;
            p.freqAvg = a.fSum / a.n;
            p.voltagePuMin = a.vMin;
            p.voltagePuAvg = a.vSum / a.n;
            p.rocofMaxAbs = a.rocofMaxAbs;
            p.samples = a.n;
            out.collect(p);
        }
    }

    // ------------------------------------------------------------ inverter energy per window

    public static class InvAcc {
        public String substationId;
        public double kwh;
        public double ratedKw;
        public long readings;

        public InvAcc() {}
    }

    public static class InverterEnergyAgg implements AggregateFunction<Reading, InvAcc, InvAcc> {
        @Override
        public InvAcc createAccumulator() {
            return new InvAcc();
        }

        @Override
        public InvAcc add(Reading r, InvAcc a) {
            a.substationId = r.substationId;
            a.ratedKw = r.ratedKw;
            a.kwh += r.intervalKwh;
            a.readings++;
            return a;
        }

        @Override
        public InvAcc getResult(InvAcc a) {
            return a;
        }

        @Override
        public InvAcc merge(InvAcc a, InvAcc b) {
            a.kwh += b.kwh;
            a.readings += b.readings;
            if (a.substationId == null) a.substationId = b.substationId;
            if (a.ratedKw == 0) a.ratedKw = b.ratedKw;
            return a;
        }
    }

    public static class InverterEnergyWindow extends ProcessWindowFunction<InvAcc, io.tarang.stream.model.Outputs.InverterWindow, String, TimeWindow> {
        @Override
        public void process(String id, Context ctx, Iterable<InvAcc> in, Collector<io.tarang.stream.model.Outputs.InverterWindow> out) {
            InvAcc a = in.iterator().next();
            var w = new io.tarang.stream.model.Outputs.InverterWindow();
            w.inverterId = id;
            w.substationId = a.substationId;
            w.windowStartMs = ctx.window().getStart();
            w.kwh = a.kwh;
            w.ratedKw = a.ratedKw;
            w.readings = a.readings;
            out.collect(w);
        }
    }

    // ------------------------------------------------------------ meter energy per tamper window

    public static class MeterAcc {
        public String transformerId;
        public String substationId;
        public double kwh;
        public double exportKwh;
        public long readings;

        public MeterAcc() {}
    }

    public static class MeterEnergyAgg implements AggregateFunction<Reading, MeterAcc, MeterAcc> {
        @Override
        public MeterAcc createAccumulator() {
            return new MeterAcc();
        }

        @Override
        public MeterAcc add(Reading r, MeterAcc a) {
            a.transformerId = r.transformerId;
            a.substationId = r.substationId;
            // Gross consumption seen by the meter: import minus export.
            a.kwh += r.intervalKwh - r.intervalExportKwh;
            a.exportKwh += r.intervalExportKwh;
            a.readings++;
            return a;
        }

        @Override
        public MeterAcc getResult(MeterAcc a) {
            return a;
        }

        @Override
        public MeterAcc merge(MeterAcc a, MeterAcc b) {
            a.kwh += b.kwh;
            a.exportKwh += b.exportKwh;
            a.readings += b.readings;
            if (a.transformerId == null) a.transformerId = b.transformerId;
            if (a.substationId == null) a.substationId = b.substationId;
            return a;
        }
    }

    public static class MeterEnergyWindow extends ProcessWindowFunction<MeterAcc, MeterWindow, String, TimeWindow> {
        @Override
        public void process(String meterId, Context ctx, Iterable<MeterAcc> in, Collector<MeterWindow> out) {
            MeterAcc a = in.iterator().next();
            MeterWindow w = new MeterWindow();
            w.meterId = meterId;
            w.transformerId = a.transformerId;
            w.substationId = a.substationId;
            w.windowStartMs = ctx.window().getStart();
            w.kwh = a.kwh;
            w.exportKwh = a.exportKwh;
            w.readings = a.readings;
            out.collect(w);
        }
    }
}
