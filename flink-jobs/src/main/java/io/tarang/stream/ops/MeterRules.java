package io.tarang.stream.ops;

import io.tarang.stream.model.Asset;
import io.tarang.stream.model.GridEvent;
import io.tarang.stream.model.Reading;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Per-meter tamper rules that need reference data, keyed by meter id, with every asset in
 * broadcast state:
 *
 * <ul>
 *   <li>TAMPER_COVER: the terminal-cover switch opens;</li>
 *   <li>TAMPER_REVERSE_FLOW: the meter runs backwards for N readings in a row although it is
 *       not registered for net metering (a net-metered home with rooftop solar may export).</li>
 * </ul>
 *
 * Readings of meters known not to be net-metered also go to a side output, which feeds the
 * peer-comparison bypass detector (solar makes consumption drops ambiguous).
 */
public class MeterRules extends KeyedBroadcastProcessFunction<String, Reading, Asset, GridEvent> {

    public static final MapStateDescriptor<String, Asset> ASSETS =
            new MapStateDescriptor<>("assets", Types.STRING, TypeInformation.of(Asset.class));
    public static final OutputTag<Reading> BYPASS_CANDIDATES = new OutputTag<>("bypass-candidates") {};

    static final double REVERSE_KW = -0.05;

    private final int reverseReadings;
    private transient ValueState<Boolean> coverOpen;
    private transient ValueState<Integer> reverseCount;
    private transient ValueState<Long> reverseStart;
    private transient Counter unknownAsset;

    public MeterRules(int reverseReadings) {
        this.reverseReadings = reverseReadings;
    }

    @Override
    public void open(OpenContext ctx) {
        coverOpen = getRuntimeContext().getState(new ValueStateDescriptor<>("coverOpen", Boolean.class));
        reverseCount = getRuntimeContext().getState(new ValueStateDescriptor<>("reverseCount", Integer.class));
        reverseStart = getRuntimeContext().getState(new ValueStateDescriptor<>("reverseStart", Long.class));
        unknownAsset = getRuntimeContext().getMetricGroup().counter("tarangUnknownAsset");
    }

    @Override
    public void processElement(Reading r, ReadOnlyContext ctx, Collector<GridEvent> out) throws Exception {
        boolean wasOpen = Boolean.TRUE.equals(coverOpen.value());
        if (r.coverOpen && !wasOpen) {
            out.collect(GridEvent.of("TAMPER_COVER", "major", "meter", r.deviceId, r.substationId,
                    r.eventTimeMs, r.eventTimeMs, 1, "terminal cover opened"));
        }
        coverOpen.update(r.coverOpen);

        ReadOnlyBroadcastState<String, Asset> assets = ctx.getBroadcastState(ASSETS);
        Asset a = assets.get(r.deviceId);
        if (a == null) {
            // Reference data not loaded yet (job just started) or an unregistered meter.
            // Skip the rules that depend on it rather than guess.
            unknownAsset.inc();
            return;
        }
        if (!a.netMetered) {
            ctx.output(BYPASS_CANDIDATES, r);
        }

        int n = reverseCount.value() == null ? 0 : reverseCount.value();
        if (r.powerKw < REVERSE_KW && !a.netMetered) {
            if (n == 0) reverseStart.update(r.eventTimeMs);
            n++;
            if (n == reverseReadings) {
                out.collect(GridEvent.of("TAMPER_REVERSE_FLOW", "major", "meter", r.deviceId, r.substationId,
                        reverseStart.value(), r.eventTimeMs, r.powerKw,
                        String.format("exporting %.2f kW without a net-metering registration", -r.powerKw)));
            }
        } else {
            n = 0;
        }
        reverseCount.update(n);
    }

    @Override
    public void processBroadcastElement(Asset a, Context ctx, Collector<GridEvent> out) throws Exception {
        BroadcastState<String, Asset> s = ctx.getBroadcastState(ASSETS);
        s.put(a.id, a);
    }
}
