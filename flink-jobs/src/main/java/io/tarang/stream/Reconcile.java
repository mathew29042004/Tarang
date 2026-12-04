package io.tarang.stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Batch job: do the lakehouse and the serving layer agree?
 *
 * <p>Reads the Paimon silver table (the system of record) and ClickHouse (the live view)
 * for the same closed window, compares import kWh per transformer-minute, and writes one
 * row to {@code tarang.reconciliation}. Both sides receive the same late corrections, and
 * both keep the highest revision, so after convergence the difference must be zero.
 *
 * <pre>java -cp '/opt/flink/lib/*:/opt/flink/usrlib/tarang.jar' io.tarang.stream.Reconcile [minutes] [lagMinutes]</pre>
 */
public class Reconcile {
    public static void main(String[] args) throws Exception {
        int minutes = args.length > 0 ? Integer.parseInt(args[0]) : 60;
        int lag = args.length > 1 ? Integer.parseInt(args[1]) : 5;
        Config c = Config.fromEnv();
        String ch = System.getenv().getOrDefault("CLICKHOUSE_URL", "http://clickhouse:8123");
        String auth = "Basic " + Base64.getEncoder().encodeToString(
                System.getenv().getOrDefault("CLICKHOUSE_AUTH", "tarang:tarang").getBytes(StandardCharsets.UTF_8));

        // Minute-aligned window [from, to), ending `lag` minutes ago so Paimon has committed.
        long now = System.currentTimeMillis();
        long to = (now / 60_000 - lag) * 60_000;
        long from = to - minutes * 60_000L;

        Map<String, Double> lake = new HashMap<>();
        TableEnvironment t = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        t.getConfig().setLocalTimeZone(ZoneId.of("Asia/Kolkata"));
        t.executeSql(Lake.catalogDdl(c));
        String sql = String.format("""
                SELECT transformer_id, window_start, import_kwh FROM lake.tarang.silver_transformer_1m
                WHERE window_start >= TO_TIMESTAMP_LTZ(%d, 3) AND window_start < TO_TIMESTAMP_LTZ(%d, 3)""", from, to);
        try (CloseableIterator<Row> it = t.executeSql(sql).collect()) {
            while (it.hasNext()) {
                Row r = it.next();
                lake.put(r.getField(0) + "|" + epochMs(r.getField(1)), ((Number) r.getField(2)).doubleValue());
            }
        }

        Map<String, Double> serving = new HashMap<>();
        String q = String.format("""
                SELECT transformer_id, toUnixTimestamp64Milli(window_start) AS ws, import_kwh
                FROM tarang.transformer_1m FINAL
                WHERE window_start >= fromUnixTimestamp64Milli(%d) AND window_start < fromUnixTimestamp64Milli(%d)
                FORMAT JSONEachRow""", from, to);
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
        HttpResponse<String> resp = http.send(HttpRequest.newBuilder(URI.create(ch + "/"))
                .header("Authorization", auth).POST(HttpRequest.BodyPublishers.ofString(q)).build(),
                HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() != 200) throw new IllegalStateException("clickhouse: " + resp.body());
        ObjectMapper om = new ObjectMapper();
        for (String line : resp.body().split("\n")) {
            if (line.isBlank()) continue;
            JsonNode n = om.readTree(line);
            serving.put(n.get("transformer_id").asText() + "|" + n.get("ws").asLong(), n.get("import_kwh").asDouble());
        }

        Set<String> keys = new HashSet<>(lake.keySet());
        keys.addAll(serving.keySet());
        double maxDiff = 0, kwhLake = 0, kwhServing = 0;
        long mismatched = 0;
        for (String k : keys) {
            double a = lake.getOrDefault(k, Double.NaN), b = serving.getOrDefault(k, Double.NaN);
            if (Double.isNaN(a) || Double.isNaN(b)) {
                mismatched++;
                if (mismatched <= 20) System.out.println("MISMATCH " + k + " lake=" + a + " serving=" + b);
                continue;
            }
            kwhLake += a;
            kwhServing += b;
            double d = Math.abs(a - b);
            maxDiff = Math.max(maxDiff, d);
            if (d > 1e-6) {
                mismatched++;
                if (mismatched <= 20) System.out.println("MISMATCH " + k + " lake=" + a + " serving=" + b);
            }
        }
        boolean ok = mismatched == 0 && !keys.isEmpty();
        String result = String.format(
                "{\"run_at\":%d,\"window_from\":%d,\"window_to\":%d,\"rows_lake\":%d,\"rows_serving\":%d,"
                        + "\"kwh_lake\":%.6f,\"kwh_serving\":%.6f,\"max_abs_diff\":%.9f,\"mismatched\":%d,\"ok\":%d}",
                now, from, to, lake.size(), serving.size(), kwhLake, kwhServing, maxDiff, mismatched, ok ? 1 : 0);
        System.out.println("RECONCILE " + result);

        String insert = "INSERT INTO tarang.reconciliation SELECT fromUnixTimestamp64Milli(run_at), "
                + "fromUnixTimestamp64Milli(window_from), fromUnixTimestamp64Milli(window_to), rows_lake, rows_serving, "
                + "kwh_lake, kwh_serving, max_abs_diff, mismatched, ok FROM input('run_at Int64, window_from Int64, "
                + "window_to Int64, rows_lake UInt64, rows_serving UInt64, kwh_lake Float64, kwh_serving Float64, "
                + "max_abs_diff Float64, mismatched UInt64, ok UInt8') FORMAT JSONEachRow";
        HttpResponse<String> ins = http.send(HttpRequest.newBuilder(
                        URI.create(ch + "/?query=" + URLEncoder.encode(insert, StandardCharsets.UTF_8)))
                .header("Authorization", auth).POST(HttpRequest.BodyPublishers.ofString(result)).build(),
                HttpResponse.BodyHandlers.ofString());
        if (ins.statusCode() != 200) throw new IllegalStateException("insert: " + ins.body());
        System.exit(ok ? 0 : 2);
    }

    static long epochMs(Object v) {
        if (v instanceof Instant i) return i.toEpochMilli();
        if (v instanceof LocalDateTime l) return l.atZone(ZoneId.of("Asia/Kolkata")).toInstant().toEpochMilli();
        throw new IllegalArgumentException("unexpected timestamp type " + v);
    }
}
