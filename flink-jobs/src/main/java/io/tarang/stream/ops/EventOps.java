package io.tarang.stream.ops;

import io.tarang.stream.model.Asset;
import io.tarang.stream.model.GridEvent;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

/** What happens to events after detection. */
public final class EventOps {
    private EventOps() {}

    /**
     * One event per episode. Keyed by (type, entity). A detection that starts within
     * {@code gap} of the previous one's last trigger is the same episode and is dropped;
     * this turns "the frequency stayed low for 9 s" into one alarm instead of nine.
     */
    public static class EpisodeSuppressor extends KeyedProcessFunction<String, GridEvent, GridEvent> {
        private transient ValueState<Long> lastTrigger;
        private transient Counter suppressed;

        @Override
        public void open(OpenContext ctx) {
            ValueStateDescriptor<Long> d = new ValueStateDescriptor<>("lastTrigger", Long.class);
            d.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofHours(6)).build());
            lastTrigger = getRuntimeContext().getState(d);
            suppressed = getRuntimeContext().getMetricGroup().counter("tarangSuppressedEvents");
        }

        static long gapMs(String type) {
            return switch (type) {
                case "UNDER_FREQUENCY", "OVER_FREQUENCY", "VOLTAGE_SAG", "SUBSTATION_OUTAGE" -> 10_000;
                default -> 15 * 60_000;
            };
        }

        @Override
        public void processElement(GridEvent e, Context ctx, Collector<GridEvent> out) throws Exception {
            Long last = lastTrigger.value();
            if (last != null && e.startMs <= last + gapMs(e.type)) {
                suppressed.inc();
                lastTrigger.update(Math.max(last, e.triggerMs));
                return;
            }
            lastTrigger.update(e.triggerMs);
            out.collect(e);
        }
    }

    /** Adds substation name, city and location from broadcast reference data. */
    public static class Enricher extends BroadcastProcessFunction<GridEvent, Asset, GridEvent> {
        @Override
        public void processElement(GridEvent e, ReadOnlyContext ctx, Collector<GridEvent> out) throws Exception {
            ReadOnlyBroadcastState<String, Asset> assets = ctx.getBroadcastState(MeterRules.ASSETS);
            Asset sub = e.substationId == null ? null : assets.get(e.substationId);
            if (sub != null) {
                e.substationName = sub.name;
                e.city = sub.city;
                e.lat = sub.lat;
                e.lon = sub.lon;
            }
            Asset ent = assets.get(e.entityId);
            if (ent != null && ent.lat != 0) {
                e.lat = ent.lat;
                e.lon = ent.lon;
                if (e.transformerId == null) e.transformerId = ent.transformerId;
            }
            out.collect(e);
        }

        @Override
        public void processBroadcastElement(Asset a, Context ctx, Collector<GridEvent> out) throws Exception {
            ctx.getBroadcastState(MeterRules.ASSETS).put(a.id, a);
        }
    }
}
