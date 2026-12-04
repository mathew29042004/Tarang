package io.tarang.stream.ops;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.windowing.triggers.Trigger;
import org.apache.flink.streaming.api.windowing.triggers.TriggerResult;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;

/**
 * Like Flink's EventTimeTrigger, but late elements do not fire the window one by one.
 *
 * <p>When a gateway comes back after ten minutes offline it uploads thousands of readings
 * at once. The default trigger would re-emit the affected minutes once per late reading.
 * This trigger fires once when the watermark passes the end of the window, and after that
 * fires at most once per {@code coalesceMs} of processing time while late data keeps coming,
 * so each correction carries a whole burst.
 */
public class CoalescingLateTrigger extends Trigger<Object, TimeWindow> {
    private final long coalesceMs;
    private final ValueStateDescriptor<Long> pendingDesc = new ValueStateDescriptor<>("latePending", Long.class);

    public CoalescingLateTrigger(long coalesceMs) {
        this.coalesceMs = coalesceMs;
    }

    @Override
    public TriggerResult onElement(Object element, long timestamp, TimeWindow window, TriggerContext ctx) throws Exception {
        if (window.maxTimestamp() <= ctx.getCurrentWatermark()) {
            ValueState<Long> pending = ctx.getPartitionedState(pendingDesc);
            if (pending.value() == null) {
                long at = ctx.getCurrentProcessingTime() + coalesceMs;
                ctx.registerProcessingTimeTimer(at);
                pending.update(at);
            }
            return TriggerResult.CONTINUE;
        }
        ctx.registerEventTimeTimer(window.maxTimestamp());
        return TriggerResult.CONTINUE;
    }

    @Override
    public TriggerResult onEventTime(long time, TimeWindow window, TriggerContext ctx) {
        return time == window.maxTimestamp() ? TriggerResult.FIRE : TriggerResult.CONTINUE;
    }

    @Override
    public TriggerResult onProcessingTime(long time, TimeWindow window, TriggerContext ctx) throws Exception {
        ValueState<Long> pending = ctx.getPartitionedState(pendingDesc);
        if (pending.value() != null && pending.value() == time) {
            pending.clear();
            return TriggerResult.FIRE;
        }
        return TriggerResult.CONTINUE;
    }

    @Override
    public void clear(TimeWindow window, TriggerContext ctx) throws Exception {
        ctx.deleteEventTimeTimer(window.maxTimestamp());
        ValueState<Long> pending = ctx.getPartitionedState(pendingDesc);
        if (pending.value() != null) {
            ctx.deleteProcessingTimeTimer(pending.value());
            pending.clear();
        }
    }

    @Override
    public String toString() {
        return "CoalescingLateTrigger(" + coalesceMs + "ms)";
    }
}
