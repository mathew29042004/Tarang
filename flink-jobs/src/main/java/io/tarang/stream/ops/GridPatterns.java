package io.tarang.stream.ops;

import io.tarang.stream.Config;
import io.tarang.stream.model.GridEvent;
import io.tarang.stream.model.Reading;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.functions.PatternProcessFunction;
import org.apache.flink.cep.nfa.aftermatch.AfterMatchSkipStrategy;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Grid events from PMU samples, with Flink CEP, keyed by substation.
 *
 * <p>Each rule needs N consecutive samples, not one, so a single noisy sample never raises
 * an alarm. CEP works in event time: it orders samples by timestamp before matching, which
 * is why the PMU stream has its own tight watermark.
 */
public final class GridPatterns {
    private GridPatterns() {}

    public static DataStream<GridEvent> detect(KeyedStream<Reading, String> pmu, Config c) {
        int n = c.frequencySamples;
        DataStream<GridEvent> under = run(pmu, "UNDER_FREQUENCY", "critical", n,
                r -> r.frequencyHz < c.underFrequencyHz && r.voltagePu >= c.outagePu, true);
        DataStream<GridEvent> over = run(pmu, "OVER_FREQUENCY", "major", n,
                r -> r.frequencyHz > c.overFrequencyHz && r.voltagePu >= c.outagePu, true);
        DataStream<GridEvent> sag = run(pmu, "VOLTAGE_SAG", "major", 3,
                r -> r.voltagePu >= c.outagePu && r.voltagePu < c.sagPu, false);
        DataStream<GridEvent> outage = run(pmu, "SUBSTATION_OUTAGE", "critical", 5,
                r -> r.voltagePu < c.outagePu, false);
        return under.union(over, sag, outage);
    }

    interface Cond extends java.io.Serializable {
        boolean test(Reading r);
    }

    private static DataStream<GridEvent> run(KeyedStream<Reading, String> pmu, String type, String severity,
                                             int times, Cond cond, boolean frequency) {
        Pattern<Reading, Reading> p = Pattern.<Reading>begin("run", AfterMatchSkipStrategy.skipPastLastEvent())
                .where(SimpleCondition.of(cond::test))
                .times(times).consecutive()
                .within(Duration.ofSeconds(Math.max(2, times)));
        return CEP.pattern(pmu, p)
                .process(new PatternProcessFunction<Reading, GridEvent>() {
                    @Override
                    public void processMatch(Map<String, List<Reading>> match, Context ctx, Collector<GridEvent> out) {
                        List<Reading> run = match.get("run");
                        Reading first = run.get(0);
                        Reading last = run.get(run.size() - 1);
                        double worst = frequency
                                ? run.stream().mapToDouble(r -> Math.abs(r.frequencyHz - 50)).max().orElse(0)
                                : run.stream().mapToDouble(r -> r.voltagePu).min().orElse(0);
                        double value = frequency ? (type.startsWith("UNDER") ? 50 - worst : 50 + worst) : worst;
                        String detail = frequency
                                ? String.format("frequency %.3f Hz for %d samples", value, run.size())
                                : String.format("voltage %.3f pu for %d samples", value, run.size());
                        out.collect(GridEvent.of(type, severity, "substation", first.substationId, first.substationId,
                                first.eventTimeMs, last.eventTimeMs, value, detail));
                    }
                })
                .name("cep-" + type.toLowerCase())
                .uid("cep-" + type.toLowerCase());
    }
}
