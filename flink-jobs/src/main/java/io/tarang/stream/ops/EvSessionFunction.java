package io.tarang.stream.ops;

import io.tarang.stream.model.GridEvent;
import io.tarang.stream.model.Outputs.EvSession;
import io.tarang.stream.model.Reading;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * EV charger state machine, keyed by charger id.
 *
 * <p>Stitches status messages into charging sessions (main output) and raises events (side
 * output) for:
 * <ul>
 *   <li>CHARGER_FAULT: the charger reports FAULTED;</li>
 *   <li>CHARGER_STUCK: it says CHARGING but delivers ~0 kW for minutes;</li>
 *   <li>HANDSHAKE_FAILURES: vehicles plug in and give up without charging, repeatedly.</li>
 * </ul>
 * The state survives restarts and job upgrades, so a session that spans a deployment is
 * still reported once, with its true start time.
 */
public class EvSessionFunction extends KeyedProcessFunction<String, Reading, EvSession> {

    public static final OutputTag<GridEvent> EVENTS = new OutputTag<>("ev-events") {};

    public static class ChargerState {
        public String state;
        public boolean sessionOpen;
        public long sessionStartMs;
        public double sessionStartKwh;
        public double peakKw;
        public long zeroSinceMs;
        public boolean zeroRun;         // currently in a run of ~0 kW readings
        public boolean stuckRaised;
        public long faultSinceMs;
        public int failedHandshakes;
        public long failWindowStartMs;
        public boolean handshakeRaised;
        public long preparingSinceMs;

        public ChargerState() {}
    }

    static final double ZERO_KW = 0.1;
    static final long HANDSHAKE_WINDOW_MS = 10 * 60_000;
    static final int HANDSHAKE_LIMIT = 3;

    private final long stuckMs;
    private transient ValueState<ChargerState> state;

    public EvSessionFunction(long stuckMs) {
        this.stuckMs = stuckMs;
    }

    @Override
    public void open(OpenContext ctx) {
        state = getRuntimeContext().getState(new ValueStateDescriptor<>("charger", ChargerState.class));
    }

    @Override
    public void processElement(Reading r, Context ctx, Collector<EvSession> out) throws Exception {
        ChargerState s = state.value();
        if (s == null) s = new ChargerState();
        step(s, r, out, e -> ctx.output(EVENTS, e), stuckMs);
        state.update(s);
    }

    interface EventSink {
        void emit(GridEvent e);
    }

    /** The state machine itself, free of Flink so it can be unit tested. */
    static void step(ChargerState s, Reading r, Collector<EvSession> sessions, EventSink events, long stuckMs) {
        String prev = s.state;
        String now = r.chargerState;
        long t = r.eventTimeMs;

        // Close a session when charging stops.
        if (s.sessionOpen && !"CHARGING".equals(now)) {
            EvSession e = new EvSession();
            e.chargerId = r.deviceId;
            e.substationId = r.substationId;
            e.transformerId = r.transformerId;
            e.startMs = s.sessionStartMs;
            e.endMs = t;
            e.energyKwh = Math.max(0, r.energyKwh - s.sessionStartKwh);
            e.peakKw = s.peakKw;
            e.maxPowerKw = r.maxPowerKw;
            e.endState = now;
            e.sessionId = r.deviceId + "-" + s.sessionStartMs;
            sessions.collect(e);
            s.sessionOpen = false;
            s.peakKw = 0;
        }

        if ("CHARGING".equals(now)) {
            if (!s.sessionOpen) {
                s.sessionOpen = true;
                s.sessionStartMs = t;
                s.sessionStartKwh = r.energyKwh;
                s.zeroRun = false;
                s.stuckRaised = false;
            }
            s.peakKw = Math.max(s.peakKw, r.powerKw);
            if (r.powerKw < ZERO_KW) {
                if (!s.zeroRun) {
                    s.zeroRun = true;
                    s.zeroSinceMs = t;
                }
                if (!s.stuckRaised && t - s.zeroSinceMs >= stuckMs) {
                    s.stuckRaised = true;
                    events.emit(GridEvent.of("CHARGER_STUCK", "minor", "charger", r.deviceId, r.substationId,
                            s.zeroSinceMs, t, r.powerKw,
                            String.format("reports CHARGING but delivers %.2f kW for %d min", r.powerKw, (t - s.zeroSinceMs) / 60_000)));
                }
            } else {
                s.zeroRun = false;
            }
        }

        if ("FAULTED".equals(now) && !"FAULTED".equals(prev)) {
            s.faultSinceMs = t;
            events.emit(GridEvent.of("CHARGER_FAULT", "minor", "charger", r.deviceId, r.substationId, t, t, 0,
                    "fault code " + (r.errorCode == null || r.errorCode.isEmpty() ? "unknown" : r.errorCode)));
        }

        if ("PREPARING".equals(now) && !"PREPARING".equals(prev)) {
            s.preparingSinceMs = t;
        }
        // Plugged in, then back to AVAILABLE without ever charging: a failed handshake.
        if ("PREPARING".equals(prev) && "AVAILABLE".equals(now)) {
            if (t - s.failWindowStartMs > HANDSHAKE_WINDOW_MS) {
                s.failWindowStartMs = s.preparingSinceMs;
                s.failedHandshakes = 0;
                s.handshakeRaised = false;
            }
            s.failedHandshakes++;
            if (s.failedHandshakes >= HANDSHAKE_LIMIT && !s.handshakeRaised) {
                s.handshakeRaised = true;
                events.emit(GridEvent.of("HANDSHAKE_FAILURES", "minor", "charger", r.deviceId, r.substationId,
                        s.failWindowStartMs, t, s.failedHandshakes,
                        s.failedHandshakes + " vehicles plugged in and left without charging in 10 min"));
            }
        }
        if ("CHARGING".equals(now)) {
            s.failedHandshakes = 0;
            s.handshakeRaised = false;
        }
        s.state = now;
    }
}
