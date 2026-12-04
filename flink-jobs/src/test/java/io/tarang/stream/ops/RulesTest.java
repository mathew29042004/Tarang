package io.tarang.stream.ops;

import io.tarang.stream.model.GridEvent;
import io.tarang.stream.model.Outputs.EvSession;
import io.tarang.stream.model.Outputs.MeterWindow;
import io.tarang.stream.model.Reading;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RulesTest {

    // ------------------------------------------------------------------ EV state machine

    static Reading charger(long tSec, String state, double kw, double kwh) {
        Reading r = new Reading();
        r.deviceId = "EVC-1";
        r.kind = "CHARGER";
        r.substationId = "SS-1";
        r.eventTimeMs = tSec * 1000;
        r.chargerState = state;
        r.powerKw = kw;
        r.energyKwh = kwh;
        r.maxPowerKw = 60;
        return r;
    }

    static class Sink<T> implements Collector<T> {
        final List<T> items = new ArrayList<>();

        @Override
        public void collect(T t) {
            items.add(t);
        }

        @Override
        public void close() {}
    }

    @Test
    void stitchesOneSessionFromStatusMessages() {
        var s = new EvSessionFunction.ChargerState();
        var sessions = new Sink<EvSession>();
        List<GridEvent> events = new ArrayList<>();
        long stuck = 300_000;
        EvSessionFunction.step(s, charger(0, "AVAILABLE", 0, 1000), sessions, events::add, stuck);
        EvSessionFunction.step(s, charger(10, "PREPARING", 0, 1000), sessions, events::add, stuck);
        EvSessionFunction.step(s, charger(30, "CHARGING", 48, 1000), sessions, events::add, stuck);
        EvSessionFunction.step(s, charger(40, "CHARGING", 50, 1000.1), sessions, events::add, stuck);
        EvSessionFunction.step(s, charger(1830, "CHARGING", 49, 1025), sessions, events::add, stuck);
        EvSessionFunction.step(s, charger(1840, "FINISHING", 0, 1025.2), sessions, events::add, stuck);
        EvSessionFunction.step(s, charger(1860, "AVAILABLE", 0, 1025.2), sessions, events::add, stuck);

        assertEquals(1, sessions.items.size());
        EvSession e = sessions.items.get(0);
        assertEquals(30_000, e.startMs);
        assertEquals(1_840_000, e.endMs);
        assertEquals(25.2, e.energyKwh, 1e-9);
        assertEquals(50, e.peakKw, 1e-9);
        assertEquals("EVC-1-30000", e.sessionId);
        assertTrue(events.isEmpty());
    }

    @Test
    void stuckChargingRaisesOneEventAfterTheThreshold() {
        var s = new EvSessionFunction.ChargerState();
        var sessions = new Sink<EvSession>();
        List<GridEvent> events = new ArrayList<>();
        for (int t = 0; t <= 600; t += 10) {
            EvSessionFunction.step(s, charger(t, "CHARGING", 0, 500), sessions, events::add, 300_000);
        }
        assertEquals(1, events.size());
        assertEquals("CHARGER_STUCK", events.get(0).type);
        assertEquals(0, events.get(0).startMs);
        assertEquals(300_000, events.get(0).triggerMs);
    }

    @Test
    void repeatedFailedHandshakesRaiseOneEvent() {
        var s = new EvSessionFunction.ChargerState();
        var sessions = new Sink<EvSession>();
        List<GridEvent> events = new ArrayList<>();
        long t = 0;
        for (int i = 0; i < 4; i++) {
            EvSessionFunction.step(s, charger(t, "PREPARING", 0, 1), sessions, events::add, 300_000);
            EvSessionFunction.step(s, charger(t + 15, "AVAILABLE", 0, 1), sessions, events::add, 300_000);
            t += 40;
        }
        assertEquals(1, events.size());
        assertEquals("HANDSHAKE_FAILURES", events.get(0).type);
        assertTrue(sessions.items.isEmpty());
    }

    @Test
    void faultIsReportedOncePerTransition() {
        var s = new EvSessionFunction.ChargerState();
        var sessions = new Sink<EvSession>();
        List<GridEvent> events = new ArrayList<>();
        Reading f = charger(0, "FAULTED", 0, 1);
        f.errorCode = "GroundFailure";
        EvSessionFunction.step(s, f, sessions, events::add, 300_000);
        EvSessionFunction.step(s, charger(60, "FAULTED", 0, 1), sessions, events::add, 300_000);
        assertEquals(1, events.size());
        assertTrue(events.get(0).detail.contains("GroundFailure"));
    }

    // ------------------------------------------------------------------ bypass detector

    static MeterWindow mw(String id, long w, double kwh) {
        MeterWindow m = new MeterWindow();
        m.meterId = id;
        m.transformerId = "DT-1";
        m.substationId = "SS-1";
        m.windowStartMs = w * 180_000;
        m.kwh = kwh;
        m.readings = 36;
        return m;
    }

    @Test
    void flagsAMeterWhoseConsumptionCollapsesWhilePeersDoNot() {
        Map<String, BypassDetector.Baseline> b = new HashMap<>();
        List<GridEvent> all = new ArrayList<>();
        for (int w = 0; w < 10; w++) {
            List<MeterWindow> ws = new ArrayList<>();
            double evening = w >= 5 ? 1.8 : 1.0; // everyone's load rises together: not suspicious
            for (int m = 0; m < 12; m++) {
                double kwh = 0.05 * (1 + m * 0.1) * evening;
                if (m == 3 && w >= 6) kwh *= 0.15;  // meter 3 is bypassed from window 6
                ws.add(mw("MT-" + m, w, kwh));
            }
            ws.forEach(x -> b.computeIfAbsent(x.meterId, k -> new BypassDetector.Baseline()));
            all.addAll(BypassDetector.evaluate("DT-1", ws, b, 3, (w + 1) * 180_000L - 1));
        }
        assertEquals(1, all.size(), "exactly one event for one bypass episode");
        GridEvent e = all.get(0);
        assertEquals("SUSPECTED_BYPASS", e.type);
        assertEquals("MT-3", e.entityId);
        assertEquals(6 * 180_000, e.startMs);
    }

    @Test
    void aMeterRunningBackwardsIsLeftToTheReverseFlowRule() {
        Map<String, BypassDetector.Baseline> b = new HashMap<>();
        List<GridEvent> all = new ArrayList<>();
        for (int w = 0; w < 10; w++) {
            List<MeterWindow> ws = new ArrayList<>();
            for (int m = 0; m < 12; m++) {
                MeterWindow x = mw("MT-" + m, w, 0.05);
                if (m == 3 && w >= 6) { x.kwh = -0.04; x.exportKwh = 0.04; } // tampered: register runs backwards
                ws.add(x);
            }
            ws.forEach(x -> b.computeIfAbsent(x.meterId, k -> new BypassDetector.Baseline()));
            all.addAll(BypassDetector.evaluate("DT-1", ws, b, 3, (w + 1) * 180_000L - 1));
        }
        assertTrue(all.isEmpty(), "reverse flow must not also be reported as bypass: " + all);
    }

    @Test
    void aTransformerWideDropIsNotTamper() {
        Map<String, BypassDetector.Baseline> b = new HashMap<>();
        List<GridEvent> all = new ArrayList<>();
        for (int w = 0; w < 10; w++) {
            List<MeterWindow> ws = new ArrayList<>();
            for (int m = 0; m < 12; m++) {
                double kwh = 0.05 * (w >= 6 ? 0.1 : 1.0); // whole area loses load (rain, holiday)
                ws.add(mw("MT-" + m, w, kwh));
            }
            ws.forEach(x -> b.computeIfAbsent(x.meterId, k -> new BypassDetector.Baseline()));
            all.addAll(BypassDetector.evaluate("DT-1", ws, b, 3, (w + 1) * 180_000L - 1));
        }
        assertTrue(all.isEmpty());
    }
}
