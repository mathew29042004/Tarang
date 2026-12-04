package io.tarang.stream.ops;

import io.tarang.stream.model.Reading;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * Per-device state, keyed by device id:
 *
 * <ol>
 *   <li><b>De-duplication</b> with an anti-replay window, the same idea IPsec uses: remember
 *       the highest sequence number seen plus a bitmap of the {@value #WINDOW} numbers below it
 *       (~85 min for a meter reporting every 5 s). A redelivered reading (MQTT QoS 1, a bridge
 *       restart, a gateway resending a batch) is dropped; a reading that is merely out of order
 *       but new is kept, even when it arrives an hour late.</li>
 *   <li><b>Interval energy</b>: the difference between this reading's cumulative register and
 *       the previous one, so windows downstream can simply add kWh up. Summing kWh is exact
 *       however often a device reports; averaging kW is not.</li>
 * </ol>
 *
 * State expires after two days without readings from a device.
 */
public class DeviceStateFunction extends KeyedProcessFunction<String, Reading, Reading> {

    /** Sequence numbers remembered below the highest one. */
    public static final int WINDOW = 1024;

    /**
     * A register increase implying more than this average power since the previous reading is
     * treated as a reset or replacement, not as consumption (it would otherwise show up as a
     * spike of megawatts in one minute).
     */
    static final double MAX_IMPLIED_KW = 200;

    /**
     * A register delta spanning more than this since the previous reading is not attributed to
     * the current minute. Devices report every few seconds; a longer silence (a gateway or the
     * whole site offline) means the delta is energy used across the gap, and putting all of it
     * in one minute showed a 100 kVA transformer at 41,000% loading after a 4-hour outage
     * (docs/INCIDENTS.md #17). As in meter-data validation (VEE), the gap is flagged: the energy
     * is counted in tarangGapEnergyWh and the per-minute series shows no data for the gap,
     * instead of a spike.
     */
    static final long MAX_GAP_MS = 15 * 60_000L;

    private transient ValueState<Long> highSeq;
    private transient ValueState<long[]> seen;     // bit i set = (highSeq - 1 - i) already seen
    private transient ValueState<Double> lastEnergy;
    private transient ValueState<Double> lastExport;
    private transient ValueState<Long> lastEventMs;
    private transient Counter duplicates;
    private transient Counter outOfOrder;
    private transient Counter gaps;
    private transient Counter gapEnergyWh;
    private transient Counter tooOld;
    private transient Counter resets;

    @Override
    public void open(OpenContext ctx) {
        StateTtlConfig ttl = StateTtlConfig.newBuilder(Duration.ofDays(2))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .build();
        highSeq = getRuntimeContext().getState(withTtl(new ValueStateDescriptor<>("highSeq", Long.class), ttl));
        seen = getRuntimeContext().getState(withTtl(new ValueStateDescriptor<>("seenWindow", long[].class), ttl));
        lastEnergy = getRuntimeContext().getState(withTtl(new ValueStateDescriptor<>("lastEnergy", Double.class), ttl));
        lastExport = getRuntimeContext().getState(withTtl(new ValueStateDescriptor<>("lastExport", Double.class), ttl));
        lastEventMs = getRuntimeContext().getState(withTtl(new ValueStateDescriptor<>("lastEventMs", Long.class), ttl));
        var g = getRuntimeContext().getMetricGroup();
        duplicates = g.counter("tarangDuplicates");
        outOfOrder = g.counter("tarangOutOfOrder");
        tooOld = g.counter("tarangTooOldToVerify");
        resets = g.counter("tarangRegisterResets");
        gaps = g.counter("tarangTelemetryGaps");
        gapEnergyWh = g.counter("tarangGapEnergyWh");
    }

    private static <T> ValueStateDescriptor<T> withTtl(ValueStateDescriptor<T> d, StateTtlConfig ttl) {
        d.enableTimeToLive(ttl);
        return d;
    }

    @Override
    public void processElement(Reading r, Context ctx, Collector<Reading> out) throws Exception {
        long s = r.seq;
        Long high = highSeq.value();
        boolean inOrder;
        if (high == null) {
            highSeq.update(s);
            seen.update(new long[WINDOW / 64]);
            inOrder = true;
        } else {
            long[] bitmap = seen.value() == null ? new long[WINDOW / 64] : seen.value();
            Verdict v = check(high, bitmap, s);
            switch (v.kind) {
                case DUPLICATE -> {
                    duplicates.inc();
                    return;
                }
                case TOO_OLD -> {
                    tooOld.inc();
                    return;
                }
                default -> {}
            }
            highSeq.update(v.high);
            seen.update(bitmap); // check() updated it in place; RocksDB needs the write
            inOrder = v.kind == Kind.NEW_HIGH;
            if (!inOrder) outOfOrder.inc();
        }

        // Interval energy only from in-order readings; an out-of-order reading's
        // register value is already covered by the later reading's delta.
        r.intervalKwh = 0;
        r.intervalExportKwh = 0;
        if (inOrder && !r.isPmu()) {
            Long prevTs = lastEventMs.value();
            Double prev = lastEnergy.value();
            Double prevE = r.isMeter() ? lastExport.value() : null;
            Delta d = delta(prevTs, prev, prevE, r.eventTimeMs, r.energyKwh, r.exportKwh);
            r.intervalKwh = d.importKwh();
            if (r.isMeter()) r.intervalExportKwh = d.exportKwh();
            switch (d.verdict()) {
                case RESET -> resets.inc();
                case GAP -> {
                    gaps.inc();
                    gapEnergyWh.inc(Math.round(d.gapKwh() * 1000));
                }
                default -> {}
            }
            lastEnergy.update(r.energyKwh);
            if (r.isMeter()) lastExport.update(r.exportKwh);
            lastEventMs.update(r.eventTimeMs);
        }
        out.collect(r);
    }

    enum DeltaVerdict { FIRST, OK, RESET, GAP }

    record Delta(DeltaVerdict verdict, double importKwh, double exportKwh, double gapKwh) {}

    /** Interval energy from two consecutive in-order readings, as a pure function for tests. */
    static Delta delta(Long prevTs, Double prevImport, Double prevExport, long ts, double importKwh, double exportKwh) {
        if (prevTs == null || prevImport == null) return new Delta(DeltaVerdict.FIRST, 0, 0, 0);
        long dt = Math.max(1, ts - prevTs);
        double di = importKwh - prevImport;
        double de = prevExport == null ? 0 : exportKwh - prevExport;
        double maxKwh = MAX_IMPLIED_KW * dt / 3_600_000.0;
        if (di < 0 || di > maxKwh || de < 0 || de > maxKwh) {
            return new Delta(DeltaVerdict.RESET, di >= 0 && di <= maxKwh ? di : 0, de >= 0 && de <= maxKwh ? de : 0, 0);
        }
        if (dt > MAX_GAP_MS) return new Delta(DeltaVerdict.GAP, 0, 0, di);
        return new Delta(DeltaVerdict.OK, di, de, 0);
    }

    enum Kind { NEW_HIGH, OUT_OF_ORDER_NEW, DUPLICATE, TOO_OLD }

    record Verdict(Kind kind, long high) {}

    /**
     * The anti-replay window as a pure function so it can be tested exhaustively. {@code bitmap}
     * is updated in place: bit i (word i/64, bit i%64) set means sequence (high - 1 - i) was seen.
     */
    static Verdict check(long high, long[] bitmap, long s) {
        int w = bitmap.length * 64;
        if (s > high) {
            long shift = s - high;
            shiftLeft(bitmap, shift);
            if (shift <= w) setBit(bitmap, (int) (shift - 1)); // the old high is now in the window
            return new Verdict(Kind.NEW_HIGH, s);
        }
        if (s == high) return new Verdict(Kind.DUPLICATE, high);
        long d = high - s;
        if (d > w) return new Verdict(Kind.TOO_OLD, high);
        int bit = (int) (d - 1);
        if (getBit(bitmap, bit)) return new Verdict(Kind.DUPLICATE, high);
        setBit(bitmap, bit);
        return new Verdict(Kind.OUT_OF_ORDER_NEW, high);
    }

    static boolean getBit(long[] b, int i) {
        return (b[i >>> 6] & (1L << (i & 63))) != 0;
    }

    static void setBit(long[] b, int i) {
        b[i >>> 6] |= 1L << (i & 63);
    }

    /** Shifts the whole multi-word bitmap towards higher bit indexes (older sequence numbers). */
    static void shiftLeft(long[] b, long n) {
        int words = b.length;
        if (n >= (long) words * 64) {
            java.util.Arrays.fill(b, 0L);
            return;
        }
        int ws = (int) (n >>> 6), bs = (int) (n & 63);
        for (int i = words - 1; i >= 0; i--) {
            long v = i - ws >= 0 ? b[i - ws] << bs : 0L;
            if (bs != 0 && i - ws - 1 >= 0) v |= b[i - ws - 1] >>> (64 - bs);
            b[i] = v;
        }
    }
}
