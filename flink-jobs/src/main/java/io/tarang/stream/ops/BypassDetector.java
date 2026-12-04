package io.tarang.stream.ops;

import io.tarang.stream.model.GridEvent;
import io.tarang.stream.model.Outputs.MeterWindow;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Suspected meter bypass: a meter whose consumption collapses while the other meters on
 * the same distribution transformer carry on as usual.
 *
 * <p>Keyed by transformer. For every tamper window it receives one {@link MeterWindow} per
 * meter. Each meter has a baseline (an exponentially weighted moving average of its own
 * consumption, kept in keyed state that outlives the window). The meter's ratio to its
 * baseline is compared with the median ratio of its peers: comparing against peers cancels
 * out what affects everyone (evening peak, rain, a holiday), so only a meter-specific drop
 * stands out. Two low windows in a row raise one event.
 */
public class BypassDetector extends ProcessWindowFunction<MeterWindow, GridEvent, String, TimeWindow> {

    public static class Baseline {
        public double ewma;
        public int windows;
        public int lowStreak;
        public boolean flagged;
        public long lowSinceMs;

        public Baseline() {}
    }

    static final double ALPHA = 0.3;
    static final double RELATIVE_THRESHOLD = 0.35;
    static final int STREAK = 2;
    static final int MIN_PEERS = 5;

    private final int warmupWindows;
    private final MapStateDescriptor<String, Baseline> desc =
            new MapStateDescriptor<>("baselines", Types.STRING, TypeInformation.of(Baseline.class));

    public BypassDetector(int warmupWindows) {
        this.warmupWindows = warmupWindows;
    }

    @Override
    public void process(String transformerId, Context ctx, Iterable<MeterWindow> in, Collector<GridEvent> out) throws Exception {
        MapState<String, Baseline> state = ctx.globalState().getMapState(desc);
        List<MeterWindow> windows = new ArrayList<>();
        Map<String, Baseline> baselines = new HashMap<>();
        for (MeterWindow w : in) {
            windows.add(w);
            Baseline b = state.get(w.meterId);
            baselines.put(w.meterId, b == null ? new Baseline() : b);
        }
        for (GridEvent e : evaluate(transformerId, windows, baselines, warmupWindows, ctx.window().maxTimestamp())) {
            out.collect(e);
        }
        for (var e : baselines.entrySet()) {
            state.put(e.getKey(), e.getValue());
        }
    }

    /** The detection rule, free of Flink so it can be unit tested. Updates baselines in place. */
    static List<GridEvent> evaluate(String transformerId, List<MeterWindow> windows, Map<String, Baseline> baselines,
                                    int warmup, long windowEndMs) {
        List<GridEvent> events = new ArrayList<>();
        Map<String, Double> ratio = new HashMap<>();
        List<Double> ratios = new ArrayList<>();
        for (MeterWindow w : windows) {
            Baseline b = baselines.get(w.meterId);
            // Only meters without net metering reach this operator, so any export means the
            // meter ran backwards: that is TAMPER_REVERSE_FLOW, raised by its own rule. Judging
            // it here too would report one tampered meter twice under two names.
            if (w.exportKwh > 1e-9) continue;
            if (b.windows >= warmup && b.ewma > 1e-6) {
                double r = w.kwh / b.ewma;
                ratio.put(w.meterId, r);
                ratios.add(r);
            }
        }
        double peerMedian = median(ratios);
        boolean enoughPeers = ratios.size() >= MIN_PEERS && peerMedian > 0.2;

        for (MeterWindow w : windows) {
            Baseline b = baselines.get(w.meterId);
            if (w.exportKwh > 1e-9) continue; // reverse flow: neither judged nor learned from
            Double r = ratio.get(w.meterId);
            boolean low = enoughPeers && r != null && r / peerMedian < RELATIVE_THRESHOLD;
            if (low) {
                if (b.lowStreak == 0) b.lowSinceMs = w.windowStartMs;
                b.lowStreak++;
                if (b.lowStreak >= STREAK && !b.flagged) {
                    b.flagged = true;
                    GridEvent e = GridEvent.of("SUSPECTED_BYPASS", "major", "meter", w.meterId, w.substationId,
                            b.lowSinceMs, windowEndMs, r / peerMedian,
                            String.format("consumption at %.0f%% of its baseline while peers are at %.0f%%",
                                    100 * r, 100 * peerMedian));
                    e.transformerId = transformerId;
                    events.add(e);
                }
                // A suspicious window does not teach the baseline.
                continue;
            }
            b.lowStreak = 0;
            b.flagged = false;
            b.ewma = b.windows == 0 ? w.kwh : ALPHA * w.kwh + (1 - ALPHA) * b.ewma;
            b.windows++;
        }
        return events;
    }

    static double median(List<Double> xs) {
        if (xs.isEmpty()) return Double.NaN;
        List<Double> s = new ArrayList<>(xs);
        s.sort(Double::compare);
        int n = s.size();
        return n % 2 == 1 ? s.get(n / 2) : (s.get(n / 2 - 1) + s.get(n / 2)) / 2;
    }
}
