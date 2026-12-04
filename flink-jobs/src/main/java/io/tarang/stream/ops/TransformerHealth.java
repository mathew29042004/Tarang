package io.tarang.stream.ops;

import io.tarang.stream.model.Asset;
import io.tarang.stream.model.GridEvent;
import io.tarang.stream.model.Outputs.ChargingLimit;
import io.tarang.stream.model.Outputs.TransformerMinute;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.ArrayList;
import java.util.List;

/**
 * Distribution-transformer health and smart charging, keyed by transformer, on the 1-minute
 * balance plus the asset registry (rating in kVA, chargers behind each transformer).
 *
 * <p>Per minute it computes the loading (net import plus EV charging over the rating at 0.9
 * power factor) and raises, after a run of consecutive minutes:
 * <ul>
 *   <li>DT_OVERLOAD: loading above 100% for 2 minutes. Overload shortens a transformer's life;</li>
 *   <li>DT_UNDERVOLTAGE / DT_OVERVOLTAGE: most meter readings outside 230 V +/- 6% for 3 minutes;</li>
 *   <li>DT_REVERSE_POWER: rooftop solar pushing more than 20% of the rating back for 3 minutes
 *       (a hosting-capacity warning).</li>
 * </ul>
 *
 * <p>Smart charging closes the loop: when a transformer with chargers behind it is overloaded,
 * a {@link ChargingLimit} (side output) caps every charger so the total fits in 85% of the
 * rating. It is refreshed while the overload lasts and released after the loading has stayed
 * below 75% for 3 minutes. The charge-point backend applies it (OCPP SetChargingProfile).
 *
 * <p>Only first emissions (revision 0) drive the rules; a late correction of an old minute
 * must not re-trigger an alarm or a control action.
 */
public class TransformerHealth extends KeyedBroadcastProcessFunction<String, TransformerMinute, Asset, GridEvent> {

    public static final OutputTag<ChargingLimit> CONTROL = new OutputTag<>("charging-limits") {};

    public static class DtState {
        public long lastWindowMs;
        public int overStreak;
        public int lowVStreak;
        public int highVStreak;
        public int reverseStreak;
        public int normalStreak;
        public long overSince;
        public long lowVSince;
        public long highVSince;
        public long reverseSince;
        public boolean overOpen;
        public boolean lowVOpen;
        public boolean highVOpen;
        public boolean reverseOpen;
        public boolean limitActive;

        public DtState() {}
    }

    static final double PF = 0.9;
    static final double OVERLOAD = 1.0;
    static final double TARGET = 0.85;
    static final double RELEASE = 0.75;
    static final double REVERSE = -0.20;
    static final double VOLTAGE_SHARE = 0.5;
    static final double MIN_CAP_KW = 3.7;      // below this most cars stop charging
    static final long LIMIT_TTL_MS = 15 * 60_000; // a cap expires on its own if Flink goes away

    private transient ValueState<DtState> state;

    @Override
    public void open(OpenContext ctx) {
        state = getRuntimeContext().getState(new ValueStateDescriptor<>("dt-health", DtState.class));
    }

    @Override
    public void processElement(TransformerMinute m, ReadOnlyContext ctx, Collector<GridEvent> out) throws Exception {
        if (m.revision > 0) return;
        var assets = ctx.getBroadcastState(MeterRules.ASSETS);
        Asset dt = assets.get(m.transformerId);
        if (dt == null || dt.kva <= 0) return;
        Asset chargers = assets.get(chargerKey(m.transformerId));
        int nChargers = chargers == null ? 0 : (int) chargers.maxPowerKw; // count stored in maxPowerKw
        DtState s = state.value();
        if (s == null) s = new DtState();
        if (m.windowStartMs <= s.lastWindowMs) return;
        Result r = evaluate(s, m, dt.kva, nChargers, System.currentTimeMillis());
        for (GridEvent e : r.events) out.collect(e);
        if (r.limit != null) ctx.output(CONTROL, r.limit);
        state.update(s);
    }

    /** Registry rows pass through; per-transformer charger counts are kept alongside them. */
    @Override
    public void processBroadcastElement(Asset a, Context ctx, Collector<GridEvent> out) throws Exception {
        var assets = ctx.getBroadcastState(MeterRules.ASSETS);
        Asset previous = assets.get(a.id);
        assets.put(a.id, a);
        if ("device".equals(a.entityType) && "CHARGER".equals(a.kind) && previous == null && a.transformerId != null) {
            String k = chargerKey(a.transformerId);
            Asset c = assets.get(k);
            if (c == null) {
                c = new Asset();
                c.entityType = "charger-count";
                c.id = k;
            }
            c.maxPowerKw += 1;
            assets.put(k, c);
        }
    }

    static String chargerKey(String transformerId) {
        return "#chargers:" + transformerId;
    }

    record Result(List<GridEvent> events, ChargingLimit limit) {}

    /** The rules, free of Flink so they can be unit tested. Updates {@code s} in place. */
    static Result evaluate(DtState s, TransformerMinute m, double kva, int nChargers, long nowMs) {
        List<GridEvent> events = new ArrayList<>();
        ChargingLimit limit = null;
        double capKw = kva * PF;
        double loadKw = m.importKw - m.exportKw + m.evKw;
        double loading = loadKw / capKw;
        long t = m.windowStartMs;
        long end = t + 60_000 - 1;
        s.lastWindowMs = t;

        // Overload
        if (loading > OVERLOAD) {
            if (s.overStreak++ == 0) s.overSince = t;
            if (s.overStreak >= 2 && !s.overOpen) {
                s.overOpen = true;
                GridEvent e = GridEvent.of("DT_OVERLOAD", "major", "transformer", m.transformerId, m.substationId,
                        s.overSince, end, 100 * loading,
                        String.format("loaded to %.0f%% of %.0f kVA (EV %.0f kW)%s", 100 * loading, kva, m.evKw,
                                nChargers > 0 && m.evKw > 1 ? "; smart charging engaged" : ""));
                e.transformerId = m.transformerId;
                events.add(e);
            }
        } else {
            s.overStreak = 0;
            if (loading < 0.95) s.overOpen = false;
        }

        // Smart charging: cap EVs so the transformer fits in TARGET of its rating.
        if (nChargers > 0 && (s.overOpen || (s.limitActive && loading > RELEASE))) {
            if (s.overOpen || s.limitActive) {
                double otherKw = loadKw - m.evKw;
                double perCharger = Math.max(MIN_CAP_KW, (TARGET * capKw - otherKw) / nChargers);
                limit = limitOf(m, perCharger, nowMs + LIMIT_TTL_MS, loading, nChargers,
                        s.limitActive ? "refresh: transformer still loaded" : "transformer overload");
                s.limitActive = true;
                s.normalStreak = 0;
            }
        } else if (s.limitActive) {
            if (loading < RELEASE) {
                if (++s.normalStreak >= 3) {
                    s.limitActive = false;
                    s.normalStreak = 0;
                    limit = limitOf(m, 0, nowMs, loading, nChargers, "released: loading back to normal");
                }
            }
        }

        // Voltage quality (statutory band 230 V +/- 6%)
        double meters = Math.max(1, m.meterReadings);
        if (m.lowVoltageReadings / meters >= VOLTAGE_SHARE) {
            if (s.lowVStreak++ == 0) s.lowVSince = t;
            if (s.lowVStreak >= 3 && !s.lowVOpen) {
                s.lowVOpen = true;
                events.add(dtEvent("DT_UNDERVOLTAGE", "minor", m, s.lowVSince, end, m.minVoltageV,
                        String.format("%.0f%% of readings below 216 V (lowest %.0f V)", 100 * m.lowVoltageReadings / meters, m.minVoltageV)));
            }
        } else {
            s.lowVStreak = 0;
            s.lowVOpen = false;
        }
        if (m.highVoltageReadings / meters >= VOLTAGE_SHARE) {
            if (s.highVStreak++ == 0) s.highVSince = t;
            if (s.highVStreak >= 3 && !s.highVOpen) {
                s.highVOpen = true;
                events.add(dtEvent("DT_OVERVOLTAGE", "minor", m, s.highVSince, end, m.maxVoltageV,
                        String.format("%.0f%% of readings above 244 V (highest %.0f V)", 100 * m.highVoltageReadings / meters, m.maxVoltageV)));
            }
        } else {
            s.highVStreak = 0;
            s.highVOpen = false;
        }

        // Reverse power flow (solar exceeding local demand)
        if (loading < REVERSE) {
            if (s.reverseStreak++ == 0) s.reverseSince = t;
            if (s.reverseStreak >= 3 && !s.reverseOpen) {
                s.reverseOpen = true;
                events.add(dtEvent("DT_REVERSE_POWER", "minor", m, s.reverseSince, end, 100 * loading,
                        String.format("rooftop solar pushing %.0f%% of the rating back to the grid", -100 * loading)));
            }
        } else {
            s.reverseStreak = 0;
            s.reverseOpen = false;
        }
        return new Result(events, limit);
    }

    static GridEvent dtEvent(String type, String severity, TransformerMinute m, long since, long end, double v, String detail) {
        GridEvent e = GridEvent.of(type, severity, "transformer", m.transformerId, m.substationId, since, end, v, detail);
        e.transformerId = m.transformerId;
        return e;
    }

    static ChargingLimit limitOf(TransformerMinute m, double kw, long until, double loading, int n, String reason) {
        ChargingLimit c = new ChargingLimit();
        c.transformerId = m.transformerId;
        c.substationId = m.substationId;
        c.limitKw = Math.round(kw * 10) / 10.0;
        c.untilMs = until;
        c.loadingPct = Math.round(1000 * loading) / 10.0;
        c.chargers = n;
        c.reason = reason;
        c.issuedMs = System.currentTimeMillis();
        return c;
    }
}
