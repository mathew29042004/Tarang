package io.tarang.stream.ops;

import io.tarang.stream.model.Community.Checkin;
import io.tarang.stream.model.Community.CommunityAlert;
import io.tarang.stream.model.Community.RejectedCheckin;
import io.tarang.stream.model.Community.StationStatus;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CommunityTest {
    static final long MIN = 60_000L;
    static final long T0 = 1_780_000_000_000L;

    static Checkin ci(String station, String client, String status, long ts, double lat, double lon, int wait) {
        Checkin c = new Checkin();
        c.checkinId = station + "|" + client + "|" + ts;
        c.stationId = station;
        c.client = client;
        c.status = status;
        c.tsMs = ts;
        c.lat = lat;
        c.lon = lon;
        c.waitMin = wait;
        return c;
    }

    static Checkin ci(String station, String client, String status, long ts) {
        return ci(station, client, status, ts, 13.0, 80.2, 0);
    }

    // ------------------------------------------------------------------ trust filter

    @Test
    void impossibleTravelIsRejectedAndDoesNotMoveTheAnchor() {
        CheckinTrustFilter.Reporter r = new CheckinTrustFilter.Reporter();
        assertNull(CheckinTrustFilter.verdict(r, ci("a", "u", "working", T0, 13.08, 80.27, 0)));      // Chennai
        String[] v = CheckinTrustFilter.verdict(r, ci("b", "u", "working", T0 + 20 * MIN, 12.97, 77.59, 0)); // Bengaluru
        assertNotNull(v);
        assertEquals("impossible_travel", v[0]);
        assertEquals(13.08, r.lastLat, 1e-9); // still anchored in Chennai
        // Five hours later Bengaluru is plausible (≈290 km at under 150 km/h).
        assertNull(CheckinTrustFilter.verdict(r, ci("b", "u", "working", T0 + 5 * 60 * MIN, 12.97, 77.59, 0)));
    }

    @Test
    void nearbyStationsAreNeverTravelViolations() {
        CheckinTrustFilter.Reporter r = new CheckinTrustFilter.Reporter();
        assertNull(CheckinTrustFilter.verdict(r, ci("a", "u", "working", T0, 13.000, 80.20, 0)));
        assertNull(CheckinTrustFilter.verdict(r, ci("b", "u", "working", T0 + 1000, 13.010, 80.21, 0))); // ~1.5 km, 1 s
    }

    @Test
    void burstsAreRejectedThenForgiven() {
        CheckinTrustFilter.Reporter r = new CheckinTrustFilter.Reporter();
        for (int i = 0; i < CheckinTrustFilter.BURST; i++) {
            assertNull(CheckinTrustFilter.verdict(r, ci("s" + i, "u", "working", T0 + i * MIN)));
        }
        assertEquals("burst", CheckinTrustFilter.verdict(r, ci("x", "u", "working", T0 + 7 * MIN))[0]);
        assertNull(CheckinTrustFilter.verdict(r, ci("y", "u", "working", T0 + 30 * MIN)));
    }

    // ------------------------------------------------------------------ station health

    @Test
    void twoDistinctBrokenReportsMakeAnOutageAndWorkingEndsIt() {
        StationHealthFunction.Health h = new StationHealthFunction.Health();
        var r1 = StationHealthFunction.apply(h, ci("s", "a", "broken", T0), T0);
        assertEquals("suspect", r1.status().state);
        assertNull(r1.alert());
        // Same driver again: still one reporter.
        assertNull(StationHealthFunction.apply(h, ci("s", "a", "broken", T0 + 5 * MIN), T0).alert());
        var r3 = StationHealthFunction.apply(h, ci("s", "b", "broken", T0 + 20 * MIN), T0);
        assertNotNull(r3.alert());
        assertEquals("PUBLIC_CHARGER_DOWN", r3.alert().type);
        assertEquals(T0, r3.alert().startMs);
        assertEquals("down", r3.status().state);
        var r4 = StationHealthFunction.apply(h, ci("s", "c", "working", T0 + 80 * MIN), T0);
        assertEquals("PUBLIC_CHARGER_RECOVERED", r4.alert().type);
        assertEquals(80.0, r4.alert().value, 1e-9);
        assertEquals("ok", r4.status().state);
        assertEquals(0, r4.status().downSinceMs);
    }

    @Test
    void brokenReportsMoreThanAnHourApartAreNotAnOutage() {
        StationHealthFunction.Health h = new StationHealthFunction.Health();
        StationHealthFunction.apply(h, ci("s", "a", "broken", T0), T0);
        assertNull(StationHealthFunction.apply(h, ci("s", "b", "broken", T0 + 61 * MIN), T0).alert());
    }

    @Test
    void aWorkingReportBetweenBrokenOnesResetsTheEvidence() {
        StationHealthFunction.Health h = new StationHealthFunction.Health();
        StationHealthFunction.apply(h, ci("s", "a", "broken", T0), T0);
        StationHealthFunction.apply(h, ci("s", "c", "working", T0 + 10 * MIN), T0);
        assertNull(StationHealthFunction.apply(h, ci("s", "b", "broken", T0 + 20 * MIN), T0).alert());
    }

    @Test
    void reliabilityDecaysWithAHalfLifeOfFourteenDays() {
        StationHealthFunction.Health h = new StationHealthFunction.Health();
        for (int i = 0; i < 6; i++) StationHealthFunction.apply(h, ci("s", "u" + i, "broken", T0 + i * 1000), T0);
        var fresh = StationHealthFunction.apply(h, ci("s", "w", "working", T0 + 10_000), T0).status();
        // 6 broken, 1 working: (1 + 2) / (7 + 4)
        assertEquals(Math.round(100.0 * 3 / 11), fresh.reliability);
        // 28 days later the old reports weigh a quarter: one new working report dominates more.
        var later = StationHealthFunction.apply(h, ci("s", "w2", "working", T0 + 28L * 24 * 60 * MIN), T0).status();
        double w = 0.25 + 1, b = 6 * 0.25;
        assertEquals(Math.round(100 * (w + 2) / (w + b + 4)), later.reliability, 1);
        assertTrue(later.reliability > fresh.reliability);
    }

    @Test
    void outOfOrderReportsAddLessWeightAndDoNotChangeTheLastStatus() {
        StationHealthFunction.Health h = new StationHealthFunction.Health();
        StationHealthFunction.apply(h, ci("s", "a", "working", T0 + 14L * 24 * 60 * MIN), T0);
        var r = StationHealthFunction.apply(h, ci("s", "b", "broken", T0), T0).status();
        assertEquals("working", r.lastStatus);
        assertEquals(1.5, r.evidence, 1e-9); // the old report counts half
    }

    @Test
    void expectedWaitDecaysWithTime() {
        StationHealthFunction.Health h = new StationHealthFunction.Health();
        var a = StationHealthFunction.apply(h, ci("s", "a", "waiting", T0, 13, 80, 40), T0).status();
        assertEquals(40.0, a.expectedWaitMin, 1e-9);
        assertEquals("busy", a.state);
        // 90 minutes later (two half-lives) a 20-minute wait: 0.5 * (40 / 4) + 0.5 * 20 = 15.
        var b = StationHealthFunction.apply(h, ci("s", "b", "waiting", T0 + 90 * MIN, 13, 80, 20), T0).status();
        assertEquals(15.0, b.expectedWaitMin, 1e-9);
    }

    // ------------------------------------------------------------------ operators, state, restore

    @Test
    void stationHealthStateSurvivesSnapshotAndRestore() throws Exception {
        OperatorSubtaskState snap;
        try (var h = harness()) {
            h.open();
            h.processElement(new StreamRecord<>(ci("s", "a", "broken", T0), T0));
            snap = h.snapshot(1, T0);
        }
        try (var h = harness()) {
            h.initializeState(snap);
            h.open();
            h.processElement(new StreamRecord<>(ci("s", "b", "broken", T0 + 5 * MIN), T0 + 5 * MIN));
            ConcurrentLinkedQueue<StreamRecord<CommunityAlert>> alerts = h.getSideOutput(StationHealthFunction.ALERTS);
            assertNotNull(alerts);
            assertEquals(1, alerts.size());
            List<StationStatus> out = h.extractOutputValues();
            assertEquals("down", out.get(0).state);
            assertEquals(2, out.get(0).version);
        }
    }

    @Test
    void trustFilterRoutesRejectionsToTheSideOutput() throws Exception {
        try (var h = new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new CheckinTrustFilter()), (Checkin x) -> x.client, Types.STRING)) {
            h.open();
            h.processElement(new StreamRecord<>(ci("a", "u", "working", T0, 13.08, 80.27, 0), T0));
            h.processElement(new StreamRecord<>(ci("b", "u", "working", T0 + MIN, 12.97, 77.59, 0), T0 + MIN));
            h.processElement(new StreamRecord<>(ci("b", "v", "working", T0 + MIN, 12.97, 77.59, 0), T0 + MIN));
            assertEquals(2, h.extractOutputValues().size());
            ConcurrentLinkedQueue<StreamRecord<RejectedCheckin>> rej = h.getSideOutput(CheckinTrustFilter.REJECTED);
            assertEquals(1, rej.size());
            assertEquals("impossible_travel", rej.peek().getValue().reason);
        }
    }

    static KeyedOneInputStreamOperatorTestHarness<String, Checkin, StationStatus> harness() throws Exception {
        return new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new StationHealthFunction()), (Checkin x) -> x.stationId, Types.STRING);
    }
}
