package io.tarang.stream;

import io.tarang.stream.model.GridEvent;
import io.tarang.stream.model.Outputs.TransformerMinute;
import io.tarang.stream.model.Reading;
import io.tarang.stream.ops.Aggregates;
import io.tarang.stream.ops.CoalescingLateTrigger;
import io.tarang.stream.ops.DeviceStateFunction;
import io.tarang.stream.ops.EventOps;
import io.tarang.stream.ops.GridPatterns;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Runs real pipeline fragments on a local MiniCluster with bounded input. */
class PipelineIT {

    static Reading pmu(String sub, long tMs, double f, double v, long seq) {
        Reading r = new Reading();
        r.deviceId = "PMU-" + sub;
        r.kind = "PMU";
        r.substationId = sub;
        r.seq = seq;
        r.eventTimeMs = tMs;
        r.frequencyHz = f;
        r.voltagePu = v;
        return r;
    }

    @Test
    void oneFrequencyEventPerExcursionAndNoneForNoise() throws Exception {
        List<Reading> in = new ArrayList<>();
        long seq = 1;
        for (int i = 0; i < 300; i++) { // 30 s at 10 Hz
            long t = 1_000_000 + i * 100L;
            double f = 50.0 + ((i % 7) - 3) * 0.004;          // normal noise
            if (i == 50) f = 49.85;                              // one bad sample: ignored
            if (i >= 100 && i < 190) f = 49.82;                  // 9 s excursion: one event
            double v = (i >= 220 && i < 224) ? 0.86 : 1.0;       // 4-sample sag
            in.add(pmu("SS-A", t, f, v, seq++));
        }
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        DataStream<Reading> s = env.fromData(in)
                .assignTimestampsAndWatermarks(WatermarkStrategy.<Reading>forBoundedOutOfOrderness(Duration.ofMillis(250))
                        .withTimestampAssigner((r, ts) -> r.eventTimeMs));
        List<GridEvent> out = new ArrayList<>();
        GridPatterns.detect(s.keyBy(r -> r.substationId), new Config())
                .keyBy(GridEvent::suppressionKey)
                .process(new EventOps.EpisodeSuppressor())
                .executeAndCollect().forEachRemaining(out::add);

        assertEquals(2, out.size(), "events: " + out);
        GridEvent uf = out.stream().filter(e -> e.type.equals("UNDER_FREQUENCY")).findFirst().orElseThrow();
        assertEquals(1_000_000 + 100 * 100L, uf.startMs);
        assertEquals(uf.startMs + 4 * 100, uf.triggerMs, "detected on the 5th consecutive sample");
        assertEquals(49.82, uf.value, 1e-9);
        assertTrue(out.stream().anyMatch(e -> e.type.equals("VOLTAGE_SAG")));
    }

    @Test
    void transformerMinuteAddsUpIntervalEnergyExactlyDespiteDuplicates() throws Exception {
        List<Reading> in = new ArrayList<>();
        // 20 meters, one reading every 5 s for 3 minutes, 0.01 kWh per interval; every 10th sent twice.
        for (int m = 0; m < 20; m++) {
            double reg = 100;
            for (int k = 0; k <= 36; k++) {
                Reading r = new Reading();
                r.deviceId = "M" + m;
                r.kind = "METER";
                r.transformerId = "DT-1";
                r.substationId = "SS-1";
                r.seq = k + 1;
                r.eventTimeMs = 60_000L * 10 + k * 5000L;
                r.energyKwh = reg;
                reg += 0.01;
                in.add(r);
                if (k % 10 == 0) in.add(r);
            }
        }
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        List<TransformerMinute> out = new ArrayList<>();
        env.fromData(in)
                .assignTimestampsAndWatermarks(WatermarkStrategy.<Reading>forBoundedOutOfOrderness(Duration.ofSeconds(10))
                        .withTimestampAssigner((r, ts) -> r.eventTimeMs))
                .keyBy(r -> r.deviceId).process(new DeviceStateFunction())
                .keyBy(r -> r.transformerId)
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
                .trigger(new CoalescingLateTrigger(2000))
                .allowedLateness(Duration.ofHours(2))
                .aggregate(new Aggregates.MinuteAgg(), new Aggregates.MinuteWindow())
                .executeAndCollect().forEachRemaining(out::add);

        double total = out.stream().mapToDouble(m -> m.importKwh).sum();
        assertEquals(20 * 36 * 0.01, total, 1e-6, "every interval counted once, duplicates removed");
        assertEquals(4, out.size(), "minutes 10, 11, 12 and the final reading at 13:00");
        TransformerMinute first = out.stream().filter(m -> m.windowStartMs == 600_000).findFirst().orElseThrow();
        assertEquals(20 * 11 * 0.01 * 60, first.importKw, 1e-6); // 11 intervals end inside minute 10
    }
}
