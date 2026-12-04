package io.tarang.stream.ops;

import io.tarang.stream.model.Reading;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Random;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;

class DeviceStateFunctionTest {

    static Reading meter(String id, long seq, double importKwh) {
        Reading r = new Reading();
        r.deviceId = id;
        r.kind = "METER";
        r.seq = seq;
        r.eventTimeMs = seq * 60_000; // one reading a minute keeps the test numbers readable
        r.energyKwh = importKwh;
        r.transformerId = "DT-1";
        return r;
    }

    @Test
    void antiReplayWindowAcceptsEachSequenceNumberExactlyOnce() {
        // Deliver 1001..2000 shuffled within blocks of 40, with every number sent twice.
        Random rnd = new Random(7);
        long high = 1000;
        long[] bitmap = new long[DeviceStateFunction.WINDOW / 64];
        TreeSet<Long> accepted = new TreeSet<>();
        long[] order = new long[2000];
        for (int i = 0; i < 1000; i++) {
            order[2 * i] = 1001 + i;
            order[2 * i + 1] = 1001 + i;
        }
        for (int start = 0; start < order.length; start += 40) { // shuffle within blocks of 40
            int end = Math.min(order.length, start + 40);
            for (int i = end - 1; i > start; i--) {
                int j = start + rnd.nextInt(i - start + 1);
                long t = order[i];
                order[i] = order[j];
                order[j] = t;
            }
        }
        int dups = 0;
        for (long s : order) {
            DeviceStateFunction.Verdict v = DeviceStateFunction.check(high, bitmap, s);
            switch (v.kind()) {
                case NEW_HIGH, OUT_OF_ORDER_NEW -> assertEquals(true, accepted.add(s), "accepted twice: " + s);
                case DUPLICATE -> dups++;
                case TOO_OLD -> throw new AssertionError("displacement < window must never be too old: " + s);
            }
            high = v.high();
        }
        assertEquals(1000, accepted.size());
        assertEquals(1000, dups);
    }

    @Test
    void windowEdgesAcrossWordBoundaries() {
        int w = DeviceStateFunction.WINDOW;
        for (long jump : new long[]{1, 63, 64, 65, 127, 128, w - 1, w}) {
            long[] b = new long[w / 64];
            var v = DeviceStateFunction.check(100, b, 100 + jump);
            assertEquals(DeviceStateFunction.Kind.NEW_HIGH, v.kind());
            // The old high is exactly `jump` below the new one: inside the window, already seen.
            assertEquals(DeviceStateFunction.Kind.DUPLICATE, DeviceStateFunction.check(v.high(), b, 100).kind(), "jump " + jump);
            if (jump > 1) {
                assertEquals(DeviceStateFunction.Kind.OUT_OF_ORDER_NEW, DeviceStateFunction.check(v.high(), b, 101).kind(), "jump " + jump);
            }
        }
        long[] b = new long[w / 64];
        var v = DeviceStateFunction.check(100, b, 100 + w);
        assertEquals(DeviceStateFunction.Kind.TOO_OLD, DeviceStateFunction.check(v.high(), b, 99).kind());
        var far = DeviceStateFunction.check(v.high(), b, v.high() + w + 5); // jump past the whole window clears it
        assertEquals(DeviceStateFunction.Kind.NEW_HIGH, far.kind());
        assertEquals(DeviceStateFunction.Kind.OUT_OF_ORDER_NEW, DeviceStateFunction.check(far.high(), b, far.high() - 3).kind());
    }

    @Test
    void anHourLateReadingIsStillAccepted() {
        long[] b = new long[DeviceStateFunction.WINDOW / 64];
        long high = 1;
        for (long s = 2; s <= 721; s++) { // 720 readings = 1 h at 5 s, with seq 300 missing
            if (s == 300) continue;
            high = DeviceStateFunction.check(high, b, s).high();
        }
        assertEquals(DeviceStateFunction.Kind.OUT_OF_ORDER_NEW, DeviceStateFunction.check(high, b, 300).kind());
        assertEquals(DeviceStateFunction.Kind.DUPLICATE, DeviceStateFunction.check(high, b, 300).kind());
    }

    @Test
    void dropsDuplicatesAndComputesIntervalEnergy() throws Exception {
        var h = new KeyedOneInputStreamOperatorTestHarness<String, Reading, Reading>(
                new KeyedProcessOperator<>(new DeviceStateFunction()), r -> r.deviceId, Types.STRING);
        h.open();
        h.processElement(new StreamRecord<>(meter("M1", 1, 100.0), 5000));
        h.processElement(new StreamRecord<>(meter("M1", 2, 100.5), 10000));
        h.processElement(new StreamRecord<>(meter("M1", 2, 100.5), 10000)); // redelivered
        h.processElement(new StreamRecord<>(meter("M1", 4, 101.5), 20000));
        h.processElement(new StreamRecord<>(meter("M1", 3, 101.0), 15000)); // out of order, new
        h.processElement(new StreamRecord<>(meter("M2", 1, 50.0), 5000));  // other key, own state

        List<Reading> out = h.extractOutputValues();
        assertEquals(List.of(1L, 2L, 4L, 3L, 1L), out.stream().map(r -> r.seq).toList());
        assertEquals(0.0, out.get(0).intervalKwh, 1e-9);   // first reading has no baseline
        assertEquals(0.5, out.get(1).intervalKwh, 1e-9);
        assertEquals(1.0, out.get(2).intervalKwh, 1e-9);   // covers seq 3 as well
        assertEquals(0.0, out.get(3).intervalKwh, 1e-9);   // late seq 3 must not double count
        double total = out.stream().filter(r -> r.deviceId.equals("M1")).mapToDouble(r -> r.intervalKwh).sum();
        assertEquals(1.5, total, 1e-9);
        h.close();
    }

    @Test
    void aRegisterJumpThatImpliesMegawattsIsAResetNotConsumption() throws Exception {
        var h = new KeyedOneInputStreamOperatorTestHarness<String, Reading, Reading>(
                new KeyedProcessOperator<>(new DeviceStateFunction()), r -> r.deviceId, Types.STRING);
        h.open();
        h.processElement(new StreamRecord<>(meter("M1", 1, 100.0), 60_000));
        h.processElement(new StreamRecord<>(meter("M1", 2, 900.0), 120_000)); // 800 kWh in a minute = 48 MW
        h.processElement(new StreamRecord<>(meter("M1", 3, 900.2), 180_000));
        h.processElement(new StreamRecord<>(meter("M1", 4, 50.0), 240_000));  // register replaced: goes down
        h.processElement(new StreamRecord<>(meter("M1", 5, 50.1), 300_000));
        List<Double> d = h.extractOutputValues().stream().map(r -> r.intervalKwh).toList();
        assertEquals(List.of(0.0, 0.0, 0.2, 0.0, 0.1), d.stream().map(x -> Math.round(x * 1e6) / 1e6).toList());
        h.close();
    }

    @Test
    void stateSurvivesASnapshotAndRestore() throws Exception {
        var h = new KeyedOneInputStreamOperatorTestHarness<String, Reading, Reading>(
                new KeyedProcessOperator<>(new DeviceStateFunction()), r -> r.deviceId, Types.STRING);
        h.open();
        h.processElement(new StreamRecord<>(meter("M1", 1, 10.0), 5000));
        h.processElement(new StreamRecord<>(meter("M1", 2, 10.2), 10000));
        var snapshot = h.snapshot(1L, 1L);
        h.close();

        var restored = new KeyedOneInputStreamOperatorTestHarness<String, Reading, Reading>(
                new KeyedProcessOperator<>(new DeviceStateFunction()), r -> r.deviceId, Types.STRING);
        restored.initializeState(snapshot);
        restored.open();
        restored.processElement(new StreamRecord<>(meter("M1", 2, 10.2), 10000)); // replayed after restart
        restored.processElement(new StreamRecord<>(meter("M1", 3, 10.5), 15000));
        List<Reading> out = restored.extractOutputValues();
        assertEquals(1, out.size());
        assertEquals(0.3, out.get(0).intervalKwh, 1e-9);
        restored.close();
    }

    @Test
    void deltaAcrossATelemetryGapIsFlaggedNotPutInOneMinute() {
        long t0 = 1_000_000L;
        // 5 s apart: normal interval energy.
        var ok = DeviceStateFunction.delta(t0, 10.0, 1.0, t0 + 5_000, 10.01, 1.0);
        assertEquals(DeviceStateFunction.DeltaVerdict.OK, ok.verdict());
        assertEquals(0.01, ok.importKwh(), 1e-9);
        // 4 h offline, 155 kWh used meanwhile (39 kW average: plausible, so not a reset).
        var gap = DeviceStateFunction.delta(t0, 10.0, 1.0, t0 + 4 * 3_600_000L, 165.0, 1.0);
        assertEquals(DeviceStateFunction.DeltaVerdict.GAP, gap.verdict());
        assertEquals(0, gap.importKwh(), 1e-9);
        assertEquals(155, gap.gapKwh(), 1e-9);
        // Just under the gap limit still counts.
        var edge = DeviceStateFunction.delta(t0, 10.0, null, t0 + DeviceStateFunction.MAX_GAP_MS, 11.0, 0);
        assertEquals(DeviceStateFunction.DeltaVerdict.OK, edge.verdict());
    }

    @Test
    void registerGoingBackwardsOrJumpingIsAReset() {
        long t0 = 1_000_000L;
        assertEquals(DeviceStateFunction.DeltaVerdict.RESET, DeviceStateFunction.delta(t0, 10.0, null, t0 + 5_000, 2.0, 0).verdict());
        // 5 kWh in 5 s = 3.6 MW: a replaced meter, not consumption.
        assertEquals(DeviceStateFunction.DeltaVerdict.RESET, DeviceStateFunction.delta(t0, 10.0, null, t0 + 5_000, 15.0, 0).verdict());
        assertEquals(DeviceStateFunction.DeltaVerdict.FIRST, DeviceStateFunction.delta(null, null, null, t0, 15.0, 0).verdict());
    }
}
