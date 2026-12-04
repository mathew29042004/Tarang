package io.tarang.stream.ops;

import io.tarang.stream.model.Community.Checkin;
import io.tarang.stream.model.Community.CommunityAlert;
import io.tarang.stream.model.Community.StationStatus;
import io.tarang.stream.model.GridEvent;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Live health of one public charger from drivers' check-ins, keyed by station.
 *
 * <ul>
 *   <li><b>Reliability</b>: working vs broken reports with exponential time decay (half-life
 *       {@code 14 days}), as a Bayesian average with two imaginary reports each way. Decay instead
 *       of a fixed 30-day window means a station that was fixed last week recovers smoothly and a
 *       report never falls off a cliff. "Waiting" counts as working (it charged in the end);
 *       "busy" says nothing about whether it works.</li>
 *   <li><b>Expected wait</b>: an EWMA of reported waits that itself decays (half-life 45 min), so
 *       a queue reported two hours ago no longer scares drivers away.</li>
 *   <li><b>Outage</b>: {@value #DOWN_REPORTERS} or more distinct drivers report it broken within
 *       {@code 60 min}, with no working report after their reports. One report alone only makes the
 *       station "suspect" (one driver may have had a card or connector problem). Down emits
 *       PUBLIC_CHARGER_DOWN; the next working report emits PUBLIC_CHARGER_RECOVERED with the
 *       downtime.</li>
 * </ul>
 *
 * Check-ins can arrive out of order across API restarts: decay is applied relative to the newest
 * report seen, so an older report adds a correspondingly smaller weight instead of inflating it.
 */
public class StationHealthFunction extends KeyedProcessFunction<String, Checkin, StationStatus> {
    public static final OutputTag<CommunityAlert> ALERTS = new OutputTag<>("community-alerts") {};

    static final double HALF_LIFE_MS = Duration.ofDays(14).toMillis();
    static final double WAIT_HALF_LIFE_MS = Duration.ofMinutes(45).toMillis();
    static final long RECENT_MS = Duration.ofHours(2).toMillis();
    static final long DOWN_WINDOW_MS = Duration.ofMinutes(60).toMillis();
    static final int DOWN_REPORTERS = 2;
    static final int MAX_REPORTERS = 500;

    /** Per-station state. Arrays (not lists) keep it a Flink POJO without Kryo. */
    public static class Health {
        public String lastStatus;
        public long lastMs;
        public int lastWaitMin;
        public double working;
        public double broken;
        public long decayRefMs;
        public double waitEwma;
        public long waitRefMs;
        public long downSinceMs;
        public int checkins;
        public long[] recentTs = new long[0];
        public String[] recentClient = new String[0];
        public String[] recentStatus = new String[0];
        public String[] reporters = new String[0];

        public Health() {}
    }

    public record Result(StationStatus status, CommunityAlert alert) {}

    static double decay(long dtMs, double halfLifeMs) {
        return Math.pow(2, -Math.max(0, dtMs) / halfLifeMs);
    }

    /** Applies one check-in to the state and returns the new status (and an alert, if any). */
    public static Result apply(Health h, Checkin c, long nowMs) {
        h.checkins++;
        boolean newest = c.tsMs >= h.lastMs;

        // Reliability with decay relative to the newest report.
        double add = 1.0;
        if (c.tsMs >= h.decayRefMs) {
            double f = decay(c.tsMs - h.decayRefMs, HALF_LIFE_MS);
            h.working *= f;
            h.broken *= f;
            h.decayRefMs = c.tsMs;
        } else {
            add = decay(h.decayRefMs - c.tsMs, HALF_LIFE_MS);
        }
        switch (c.status) {
            case "working", "waiting" -> h.working += add;
            case "broken" -> h.broken += add;
            default -> { }
        }

        // Expected wait.
        if (!"broken".equals(c.status) && c.tsMs >= h.waitRefMs) {
            double prev = h.waitEwma * decay(c.tsMs - h.waitRefMs, WAIT_HALF_LIFE_MS);
            double wait = "working".equals(c.status) ? 0 : Math.max(0, c.waitMin);
            h.waitEwma = h.waitRefMs == 0 ? wait : 0.5 * prev + 0.5 * wait;
            h.waitRefMs = c.tsMs;
        }

        // Recent reports (for the outage rule), newest last.
        long ref = Math.max(c.tsMs, h.lastMs);
        List<Integer> keep = new ArrayList<>();
        for (int i = 0; i < h.recentTs.length; i++) if (h.recentTs[i] > ref - RECENT_MS) keep.add(i);
        int n = keep.size();
        long[] ts = new long[n + 1];
        String[] cl = new String[n + 1];
        String[] st = new String[n + 1];
        for (int k = 0; k < n; k++) {
            int i = keep.get(k);
            ts[k] = h.recentTs[i];
            cl[k] = h.recentClient[i];
            st[k] = h.recentStatus[i];
        }
        ts[n] = c.tsMs;
        cl[n] = c.client;
        st[n] = c.status;
        h.recentTs = ts;
        h.recentClient = cl;
        h.recentStatus = st;

        if (newest) {
            h.lastStatus = c.status;
            h.lastMs = c.tsMs;
            h.lastWaitMin = c.waitMin;
        }
        if (h.reporters.length < MAX_REPORTERS && !Arrays.asList(h.reporters).contains(c.client)) {
            h.reporters = Arrays.copyOf(h.reporters, h.reporters.length + 1);
            h.reporters[h.reporters.length - 1] = c.client;
        }

        // Outage state machine.
        CommunityAlert alert = null;
        if (h.downSinceMs == 0) {
            long lastWorking = Long.MIN_VALUE;
            for (int i = 0; i < ts.length; i++) {
                if (("working".equals(st[i]) || "waiting".equals(st[i])) && ts[i] > lastWorking) lastWorking = ts[i];
            }
            Set<String> who = new HashSet<>();
            long earliest = Long.MAX_VALUE;
            for (int i = 0; i < ts.length; i++) {
                if ("broken".equals(st[i]) && ts[i] > lastWorking && ts[i] > ref - DOWN_WINDOW_MS) {
                    who.add(cl[i]);
                    earliest = Math.min(earliest, ts[i]);
                }
            }
            if (who.size() >= DOWN_REPORTERS) {
                h.downSinceMs = earliest;
                alert = alert("PUBLIC_CHARGER_DOWN", c, earliest, nowMs, who.size(),
                        who.size() + " drivers reported it not working within an hour");
            }
        } else if (newest && ("working".equals(c.status) || "waiting".equals(c.status))) {
            double minutes = (c.tsMs - h.downSinceMs) / 60_000.0;
            alert = alert("PUBLIC_CHARGER_RECOVERED", c, h.downSinceMs, nowMs, minutes,
                    String.format("working again after %.0f min", minutes));
            h.downSinceMs = 0;
        }

        StationStatus s = new StationStatus();
        s.stationId = c.stationId;
        s.lastStatus = h.lastStatus;
        s.lastMs = h.lastMs;
        s.lastWaitMin = h.lastWaitMin;
        s.reliability = (int) Math.round(100 * (h.working + 2) / (h.working + h.broken + 4));
        s.evidence = Math.round((h.working + h.broken) * 1000) / 1000.0;
        s.expectedWaitMin = Math.round(h.waitEwma * 10) / 10.0;
        s.downSinceMs = h.downSinceMs;
        s.checkins = h.checkins;
        s.distinctReporters = h.reporters.length;
        s.version = h.checkins;
        s.checkinTsMs = c.tsMs;
        s.emittedMs = nowMs;
        if (h.downSinceMs > 0) s.state = "down";
        else if ("broken".equals(h.lastStatus)) s.state = "suspect";
        else if (("busy".equals(h.lastStatus) || "waiting".equals(h.lastStatus)) && h.waitEwma >= 5) s.state = "busy";
        else s.state = "ok";
        return new Result(s, alert);
    }

    static CommunityAlert alert(String type, Checkin c, long startMs, long nowMs, double value, String detail) {
        CommunityAlert a = new CommunityAlert();
        a.type = type;
        a.stationId = c.stationId;
        a.startMs = startMs;
        a.detectedMs = nowMs;
        a.value = value;
        a.detail = detail;
        a.lat = c.lat;
        a.lon = c.lon;
        a.alertId = GridEvent.id(type, c.stationId, startMs);
        return a;
    }

    private transient ValueState<Health> state;
    private transient Counter downs;

    @Override
    public void open(OpenContext ctx) {
        ValueStateDescriptor<Health> d = new ValueStateDescriptor<>("station-health", Health.class);
        d.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofDays(400)).build());
        state = getRuntimeContext().getState(d);
        downs = getRuntimeContext().getMetricGroup().counter("tarangPublicChargersDown");
    }

    @Override
    public void processElement(Checkin c, Context ctx, Collector<StationStatus> out) throws Exception {
        Health h = state.value();
        if (h == null) h = new Health();
        Result r = apply(h, c, System.currentTimeMillis());
        state.update(h);
        out.collect(r.status());
        if (r.alert() != null) {
            if ("PUBLIC_CHARGER_DOWN".equals(r.alert().type)) downs.inc();
            ctx.output(ALERTS, r.alert());
        }
    }
}
