package io.tarang.stream.ops;

import io.tarang.stream.model.GridEvent;
import io.tarang.stream.model.Outputs.InverterWindow;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Rooftop inverters producing far less than their neighbours: soiling, a failed string, a
 * derated or tripping inverter.
 *
 * <p>Keyed by substation. Every inverter's specific yield (kWh per kW installed) in a window is
 * compared with the median of the other inverters under the same substation, which share the
 * same sun and clouds, so weather cancels out without any irradiance sensor. Below 50% of the
 * peer median for 2 windows in a row raises one event. Windows where the peers themselves
 * produce almost nothing (night, heavy cloud) are skipped.
 */
public class InverterPeerDetector extends ProcessWindowFunction<InverterWindow, GridEvent, String, TimeWindow> {

    static final double THRESHOLD = 0.5;
    static final int STREAK = 2;
    static final int MIN_PEERS = 4;
    /** Peer median below this specific yield per hour (kWh/kWp/h) means it is too dark to judge. */
    static final double MIN_YIELD_PER_HOUR = 0.08;

    private final MapStateDescriptor<String, Integer> desc =
            new MapStateDescriptor<>("inverter-low-streak", Types.STRING, Types.INT);

    @Override
    public void process(String substationId, Context ctx, Iterable<InverterWindow> in, Collector<GridEvent> out) throws Exception {
        MapState<String, Integer> streaks = ctx.globalState().getMapState(desc);
        List<InverterWindow> ws = new ArrayList<>();
        Map<String, Integer> s = new HashMap<>();
        for (InverterWindow w : in) {
            ws.add(w);
            Integer v = streaks.get(w.inverterId);
            s.put(w.inverterId, v == null ? 0 : v);
        }
        double hours = (ctx.window().getEnd() - ctx.window().getStart()) / 3_600_000.0;
        for (GridEvent e : evaluate(ws, s, hours, ctx.window().maxTimestamp())) out.collect(e);
        for (var e : s.entrySet()) streaks.put(e.getKey(), e.getValue());
    }

    /**
     * The rule, free of Flink. {@code streaks} holds each inverter's count of consecutive low
     * windows (negative once an event was raised, so it is raised once per episode).
     */
    static List<GridEvent> evaluate(List<InverterWindow> ws, Map<String, Integer> streaks, double hours, long windowEnd) {
        List<GridEvent> events = new ArrayList<>();
        List<Double> yields = new ArrayList<>();
        for (InverterWindow w : ws) if (w.ratedKw > 0) yields.add(w.kwh / w.ratedKw);
        if (yields.size() < MIN_PEERS) return events;
        double median = BypassDetector.median(yields);
        if (median / hours < MIN_YIELD_PER_HOUR) return events;
        for (InverterWindow w : ws) {
            if (w.ratedKw <= 0) continue;
            double ratio = (w.kwh / w.ratedKw) / median;
            int st = streaks.getOrDefault(w.inverterId, 0);
            if (ratio < THRESHOLD) {
                if (st >= 0) {
                    st++;
                    if (st >= STREAK) {
                        events.add(GridEvent.of("INVERTER_UNDERPERFORMING", "minor", "inverter", w.inverterId,
                                w.substationId, w.windowStartMs - (STREAK - 1) * (long) (hours * 3_600_000), windowEnd,
                                ratio, String.format("producing %.0f%% of what its neighbours make per kW installed", 100 * ratio)));
                        st = -1;
                    }
                }
            } else {
                st = 0;
            }
            streaks.put(w.inverterId, st);
        }
        return events;
    }
}
