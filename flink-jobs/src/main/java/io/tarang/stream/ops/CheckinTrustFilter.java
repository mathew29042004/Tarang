package io.tarang.stream.ops;

import io.tarang.stream.model.Community.Checkin;
import io.tarang.stream.model.Community.RejectedCheckin;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.Duration;
import java.util.Arrays;

/**
 * Drops check-ins that a real driver could not have made, keyed by (hashed) client.
 *
 * <ul>
 *   <li><b>Impossible travel</b>: this client's previous accepted check-in was at a station so
 *       far away that getting here would need more than {@value #MAX_KMH} km/h (ignored under
 *       {@value #MIN_KM} km, where GPS-free station picking can legitimately jump).</li>
 *   <li><b>Burst</b>: more than {@value #BURST} check-ins from one client in
 *       {@value #BURST_MINUTES} minutes, which no one charging a car does.</li>
 * </ul>
 *
 * A rejected check-in never moves the client's anchor location, so a spammer cannot "walk" the
 * anchor along with fake reports. The API's per-station rate limit catches repeats at one
 * station; this catches the cross-station patterns only a keyed, stateful operator can see.
 */
public class CheckinTrustFilter extends KeyedProcessFunction<String, Checkin, Checkin> {
    public static final OutputTag<RejectedCheckin> REJECTED = new OutputTag<>("rejected-checkins") {};

    static final double MAX_KMH = 150;
    static final double MIN_KM = 3;
    static final int BURST = 6;
    static final int BURST_MINUTES = 10;

    /** Per-client state: last accepted location and recent attempt times. */
    public static class Reporter {
        public long lastTs;
        public double lastLat;
        public double lastLon;
        public long[] recent = new long[0];

        public Reporter() {}
    }

    /** Null to accept; otherwise the reason. Updates {@code r} in place. */
    public static String[] verdict(Reporter r, Checkin c) {
        long from = c.tsMs - BURST_MINUTES * 60_000L;
        long[] kept = Arrays.stream(r.recent).filter(t -> t > from).toArray();
        String[] out = null;
        if (kept.length >= BURST) {
            out = new String[] {"burst", kept.length + " check-ins in " + BURST_MINUTES + " min"};
        } else if (r.lastTs > 0) {
            double km = Geo.haversineKm(r.lastLat, r.lastLon, c.lat, c.lon);
            double hours = Math.max(Math.abs(c.tsMs - r.lastTs), 1_000) / 3_600_000.0;
            if (km > MIN_KM && km / hours > MAX_KMH) {
                out = new String[] {"impossible_travel",
                        String.format("%.1f km in %.1f min (%.0f km/h)", km, hours * 60, km / hours)};
            }
        }
        long[] next = Arrays.copyOf(kept, kept.length + 1);
        next[kept.length] = c.tsMs;
        r.recent = next;
        if (out == null) {
            r.lastTs = c.tsMs;
            r.lastLat = c.lat;
            r.lastLon = c.lon;
        }
        return out;
    }

    private transient ValueState<Reporter> state;
    private transient Counter accepted;
    private transient Counter rejected;

    @Override
    public void open(OpenContext ctx) {
        ValueStateDescriptor<Reporter> d = new ValueStateDescriptor<>("reporter", Reporter.class);
        d.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofDays(1)).build());
        state = getRuntimeContext().getState(d);
        accepted = getRuntimeContext().getMetricGroup().counter("tarangCheckinsAccepted");
        rejected = getRuntimeContext().getMetricGroup().counter("tarangCheckinsRejected");
    }

    @Override
    public void processElement(Checkin c, Context ctx, Collector<Checkin> out) throws Exception {
        Reporter r = state.value();
        if (r == null) r = new Reporter();
        String[] v = verdict(r, c);
        state.update(r);
        if (v == null) {
            accepted.inc();
            out.collect(c);
            return;
        }
        rejected.inc();
        RejectedCheckin x = new RejectedCheckin();
        x.checkinId = c.checkinId;
        x.stationId = c.stationId;
        x.client = c.client;
        x.tsMs = c.tsMs;
        x.reason = v[0];
        x.detail = v[1];
        ctx.output(REJECTED, x);
    }
}
