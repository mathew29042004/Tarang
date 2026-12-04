package io.tarang.stream.ops;

import io.tarang.stream.model.GridEvent;
import io.tarang.stream.model.Outputs.ChargingLimit;
import io.tarang.stream.model.Outputs.InverterWindow;
import io.tarang.stream.model.Outputs.TransformerMinute;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GridAssetRulesTest {

    // ------------------------------------------------------------------ transformer health

    /** A 100 kVA transformer (90 kW at 0.9 pf) with four chargers behind it. */
    static TransformerMinute minute(int i, double houseKw, double evKw) {
        TransformerMinute m = new TransformerMinute();
        m.transformerId = "DT-1";
        m.substationId = "SS-1";
        m.windowStartMs = 1_000_000L * 60 + i * 60_000L;
        m.importKw = houseKw;
        m.evKw = evKw;
        m.meterReadings = 360;
        m.minVoltageV = 225;
        m.maxVoltageV = 235;
        return m;
    }

    @Test
    void overloadRaisesOneAlarmAndCapsChargersToFitTheRating() {
        var s = new TransformerHealth.DtState();
        List<GridEvent> events = new ArrayList<>();
        List<ChargingLimit> limits = new ArrayList<>();
        // 3 normal minutes, then a depot plugs in four buses: 40 kW houses + 240 kW EV = 311%.
        double[] ev = {0, 0, 0, 240, 240, 240, 60, 60, 60, 0, 0, 0, 0};
        for (int i = 0; i < ev.length; i++) {
            var r = TransformerHealth.evaluate(s, minute(i, 40, ev[i]), 100, 4, 0);
            events.addAll(r.events());
            if (r.limit() != null) limits.add(r.limit());
        }
        List<GridEvent> overloads = events.stream().filter(e -> e.type.equals("DT_OVERLOAD")).toList();
        assertEquals(1, overloads.size(), "one alarm per overload episode");
        assertEquals(minute(3, 0, 0).windowStartMs, overloads.get(0).startMs);
        assertTrue(overloads.get(0).detail.contains("smart charging engaged"));

        ChargingLimit first = limits.get(0);
        // Fit in 85% of 90 kW = 76.5 kW; houses take 40, so 36.5 kW over 4 chargers.
        assertEquals(9.1, first.limitKw, 0.05);
        // Released (limit 0) after 3 minutes below 75%.
        ChargingLimit last = limits.get(limits.size() - 1);
        assertEquals(0, last.limitKw, 1e-9);
        assertTrue(last.reason.startsWith("released"));
    }

    @Test
    void noChargersMeansAlarmButNoControl() {
        var s = new TransformerHealth.DtState();
        ChargingLimit any = null;
        int alarms = 0;
        for (int i = 0; i < 5; i++) {
            var r = TransformerHealth.evaluate(s, minute(i, 120, 0), 100, 0, 0);
            alarms += r.events().size();
            if (r.limit() != null) any = r.limit();
        }
        assertEquals(1, alarms);
        assertNull(any);
    }

    @Test
    void oneHotMinuteIsNotAnOverload() {
        var s = new TransformerHealth.DtState();
        int alarms = 0;
        for (int i = 0; i < 6; i++) {
            alarms += TransformerHealth.evaluate(s, minute(i, i == 2 ? 120 : 50, 0), 100, 0, 0).events().size();
        }
        assertEquals(0, alarms);
    }

    @Test
    void voltageAndReversePowerRules() {
        var s = new TransformerHealth.DtState();
        List<GridEvent> events = new ArrayList<>();
        for (int i = 0; i < 4; i++) { // stuck tap: most readings above 244 V
            TransformerMinute m = minute(i, 40, 0);
            m.highVoltageReadings = 300;
            m.maxVoltageV = 251;
            events.addAll(TransformerHealth.evaluate(s, m, 100, 0, 0).events());
        }
        for (int i = 4; i < 8; i++) { // noon: solar exports 30 kW net (-33%)
            TransformerMinute m = minute(i, 0, 0);
            m.exportKw = 30;
            events.addAll(TransformerHealth.evaluate(s, m, 100, 0, 0).events());
        }
        assertEquals(List.of("DT_OVERVOLTAGE", "DT_REVERSE_POWER"), events.stream().map(e -> e.type).toList());
    }

    // ------------------------------------------------------------------ inverter peers

    static InverterWindow inv(String id, long w, double kwh) {
        InverterWindow x = new InverterWindow();
        x.inverterId = id;
        x.substationId = "SS-1";
        x.windowStartMs = w * 180_000;
        x.kwh = kwh;
        x.ratedKw = 5;
        return x;
    }

    @Test
    void anInverterAtAThirdOfItsNeighboursIsFlaggedOnce() {
        Map<String, Integer> streaks = new HashMap<>();
        List<GridEvent> all = new ArrayList<>();
        for (int w = 0; w < 6; w++) {
            List<InverterWindow> ws = new ArrayList<>();
            double sun = 0.2 + 0.05 * w;  // a sunny morning, clouds or not: the same for everyone
            for (int i = 0; i < 8; i++) {
                double kwh = sun * (0.95 + 0.01 * i);
                if (i == 2 && w >= 2) kwh *= 0.35; // soiled panel from window 2
                ws.add(inv("INV-" + i, w, kwh));
            }
            all.addAll(InverterPeerDetector.evaluate(ws, streaks, 0.05, (w + 1) * 180_000L - 1));
        }
        assertEquals(1, all.size());
        assertEquals("INV-2", all.get(0).entityId);
        assertEquals("INVERTER_UNDERPERFORMING", all.get(0).type);
    }

    @Test
    void nightTimeIsNotJudged() {
        Map<String, Integer> streaks = new HashMap<>();
        List<InverterWindow> ws = new ArrayList<>();
        for (int i = 0; i < 8; i++) ws.add(inv("INV-" + i, 0, i == 0 ? 0 : 0.001));
        assertTrue(InverterPeerDetector.evaluate(ws, streaks, 0.05, 1).isEmpty());
        assertTrue(InverterPeerDetector.evaluate(ws, streaks, 0.05, 2).isEmpty());
        assertNotNull(streaks);
    }
}
