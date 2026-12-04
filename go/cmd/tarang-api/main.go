// tarang-api serves the live grid map: read-only JSON over ClickHouse, a
// server-sent-events stream of grid events straight from Kafka, and the UI.
package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mathew29042004/tarang/go/internal/wire"
)

type server struct {
	ch      string
	user    string
	pass    string
	http    *http.Client
	log     *slog.Logger
	mu      sync.Mutex
	clients map[chan sseMsg]struct{}
	cacheMu sync.Mutex
	cache   map[string]cached
	comm    *community
	flink   string
}

type cached struct {
	at   time.Time
	body []byte
}

func main() {
	var (
		chURL    = flag.String("clickhouse", "http://localhost:8123", "ClickHouse HTTP endpoint")
		chUser   = flag.String("ch-user", "tarang", "ClickHouse user")
		chPass   = flag.String("ch-password", "tarang", "ClickHouse password")
		brokers  = flag.String("kafka", "localhost:9092", "Kafka bootstrap servers")
		uiDir    = flag.String("ui", "", "directory with the built UI")
		flinkURL = flag.String("flink", "http://flink-jobmanager:8081", "Flink REST endpoint (checkpoint health)")
		addr     = flag.String("addr", ":8080", "listen address")
	)
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	s := &server{ch: *chURL, user: *chUser, pass: *chPass, log: log,
		http:    &http.Client{Timeout: 15 * time.Second},
		clients: map[chan sseMsg]struct{}{}, cache: map[string]cached{}, flink: *flinkURL}
	go s.relayEvents(ctx, *brokers)
	s.startCommunity(ctx, *brokers)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.HandleFunc("GET /api/overview", s.overview)
	mux.HandleFunc("GET /api/substations", s.substations)
	mux.HandleFunc("GET /api/substations/{id}", s.substation)
	mux.HandleFunc("GET /api/events", s.events)
	mux.HandleFunc("GET /api/ev", s.ev)
	mux.HandleFunc("GET /api/pipeline", s.pipeline)
	mux.HandleFunc("GET /api/stream", s.stream)
	mux.HandleFunc("GET /api/transformers", s.transformers)
	mux.HandleFunc("GET /api/charging", s.charging)
	mux.HandleFunc("GET /api/gateways", s.gateways)
	mux.HandleFunc("POST /api/events/{id}/ack", s.ack)
	mux.HandleFunc("GET /api/outages", s.outages)
	mux.HandleFunc("GET /api/forecast", s.forecast)
	mux.HandleFunc("GET /api/events.csv", s.eventsCSV)
	mux.HandleFunc("GET /api/public-chargers", s.publicChargers)
	mux.HandleFunc("GET /api/public-chargers/live", s.chargerLive)
	mux.HandleFunc("GET /api/public-chargers/detail", s.chargerDetail)
	mux.HandleFunc("POST /api/public-chargers/checkin", s.chargerCheckin)
	mux.HandleFunc("GET /api/charging-deserts", s.chargingDeserts)
	mux.HandleFunc("GET /api/public-chargers/alerts", s.chargerAlerts)
	mux.HandleFunc("GET /api/public-chargers/history", s.networkHistory)
	mux.HandleFunc("GET /api/public-chargers/h3", s.coverageH3)
	mux.HandleFunc("GET /api/community/pipeline", s.communityPipeline)
	mux.HandleFunc("GET /api/public-chargers/quality", s.dataQuality)
	if *uiDir != "" {
		fs := http.FileServer(http.Dir(*uiDir))
		mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
			if _, err := os.Stat(filepath.Join(*uiDir, filepath.Clean(r.URL.Path))); err != nil {
				http.ServeFile(w, r, filepath.Join(*uiDir, "index.html")) // single-page app
				return
			}
			fs.ServeHTTP(w, r)
		})
	}
	srv := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	log.Info("api listening", "addr", *addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Error("listen", "err", err)
		os.Exit(1)
	}
}

// query runs SQL with typed ClickHouse parameters ({name:Type} in the SQL)
// and returns the "data" rows. Results are cached for ttl.
func (s *server) query(ctx context.Context, sql string, params map[string]string, ttl time.Duration) ([]map[string]any, error) {
	key := sql
	for k, v := range params {
		key += "|" + k + "=" + v
	}
	if ttl > 0 {
		s.cacheMu.Lock()
		c, ok := s.cache[key]
		s.cacheMu.Unlock()
		if ok && time.Since(c.at) < ttl {
			return decodeRows(c.body)
		}
	}
	q := url.Values{}
	q.Set("default_format", "JSON")
	q.Set("output_format_json_quote_64bit_integers", "0")
	q.Set("max_execution_time", "10")
	for k, v := range params {
		q.Set("param_"+k, v)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.ch+"/?"+q.Encode(), stringsReader(sql))
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth(s.user, s.pass)
	resp, err := s.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("clickhouse %d: %.300s", resp.StatusCode, body)
	}
	if ttl > 0 {
		s.cacheMu.Lock()
		s.cache[key] = cached{time.Now(), body}
		s.cacheMu.Unlock()
	}
	return decodeRows(body)
}

func decodeRows(body []byte) ([]map[string]any, error) {
	if len(strings.TrimSpace(string(body))) == 0 {
		return []map[string]any{}, nil // INSERT and other statements return no body
	}
	var out struct {
		Data []map[string]any `json:"data"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, err
	}
	if out.Data == nil {
		out.Data = []map[string]any{}
	}
	return out.Data, nil
}

func (s *server) reply(w http.ResponseWriter, v any, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if err != nil {
		s.log.Warn("query failed", "err", err)
		w.WriteHeader(http.StatusBadGateway)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}
	_ = json.NewEncoder(w).Encode(v)
}

// Latest closed minute: Flink emits a minute once the watermark (10 s) passes
// its end, and ClickHouse flushes its Kafka consumer every second.
const closedMinute = `(SELECT max(window_start) FROM tarang.transformer_1m WHERE window_start <= now() - INTERVAL 75 SECOND)`

func (s *server) overview(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	series, err := s.query(ctx, `
		SELECT toUnixTimestamp64Milli(window_start) AS ts,
		       round(sum(import_kw) / 1000, 3) AS import_mw, round(sum(export_kw) / 1000, 3) AS export_mw,
		       round(sum(solar_kw) / 1000, 3) AS solar_mw, round(sum(gross_load_kw) / 1000, 3) AS load_mw,
		       sum(meter_readings) AS readings, max(revision) AS max_revision
		FROM tarang.transformer_1m FINAL
		WHERE window_start >= now() - INTERVAL 3 HOUR AND window_start <= now() - INTERVAL 75 SECOND
		GROUP BY window_start ORDER BY window_start`, nil, 5*time.Second)
	if err != nil {
		s.reply(w, nil, err)
		return
	}
	freq, err := s.query(ctx, `
		SELECT toUnixTimestamp64Milli(window_start) AS ts, round(avg(freq_avg), 4) AS f,
		       round(min(freq_min), 4) AS fmin, round(max(freq_max), 4) AS fmax
		FROM tarang.phasor_1s WHERE window_start >= now() - INTERVAL 10 MINUTE
		GROUP BY window_start ORDER BY window_start`, nil, time.Second)
	if err != nil {
		s.reply(w, nil, err)
		return
	}
	counts, err := s.query(ctx, `
		SELECT
		  (SELECT count() FROM tarang.assets FINAL WHERE entity_type = 'substation') AS substations,
		  (SELECT count() FROM tarang.assets FINAL WHERE kind = 'METER') AS meters,
		  (SELECT count() FROM tarang.assets FINAL WHERE kind = 'INVERTER') AS inverters,
		  (SELECT count() FROM tarang.assets FINAL WHERE kind = 'CHARGER') AS chargers,
		  (SELECT count() FROM tarang.events FINAL WHERE start_time > now() - INTERVAL 1 HOUR) AS events_1h`, nil, 10*time.Second)
	if err != nil {
		s.reply(w, nil, err)
		return
	}
	s.reply(w, map[string]any{"series": series, "frequency": freq, "counts": first(counts)}, nil)
}

func first(rows []map[string]any) map[string]any {
	if len(rows) == 0 {
		return map[string]any{}
	}
	return rows[0]
}

func (s *server) substations(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	rows, err := s.query(ctx, `
		WITH load AS (
		    SELECT substation_id, sum(import_kw) AS import_kw, sum(export_kw) AS export_kw,
		           sum(solar_kw) AS solar_kw, sum(gross_load_kw) AS load_kw, sum(meter_readings) AS readings
		    FROM tarang.transformer_1m FINAL WHERE window_start = `+closedMinute+`
		    GROUP BY substation_id),
		pmu AS (
		    SELECT substation_id, argMax(voltage_pu_avg, window_start) AS voltage_pu,
		           argMax(freq_avg, window_start) AS freq
		    FROM tarang.phasor_1s WHERE window_start > now() - INTERVAL 30 SECOND GROUP BY substation_id),
		ev AS (
		    SELECT substation_id, count() AS events_30m, max(severity = 'critical') AS critical
		    FROM tarang.events FINAL WHERE start_time > now() - INTERVAL 30 MINUTE GROUP BY substation_id)
		SELECT a.id AS id, a.name AS name, a.city AS city, a.lat AS lat, a.lon AS lon, a.nominal_kv AS kv,
		       round(load.import_kw, 1) AS import_kw, round(load.export_kw, 1) AS export_kw,
		       round(load.solar_kw, 1) AS solar_kw, round(load.load_kw, 1) AS load_kw, load.readings AS readings,
		       round(pmu.voltage_pu, 4) AS voltage_pu, round(pmu.freq, 4) AS freq,
		       ev.events_30m AS events_30m, ev.critical AS critical
		FROM (SELECT * FROM tarang.assets FINAL WHERE entity_type = 'substation') AS a
		LEFT JOIN load ON load.substation_id = a.id
		LEFT JOIN pmu ON pmu.substation_id = a.id
		LEFT JOIN ev ON ev.substation_id = a.id
		ORDER BY a.id`, nil, 3*time.Second)
	s.reply(w, rows, err)
}

var idRe = regexp.MustCompile(`^[A-Z0-9-]{3,40}$`)

func (s *server) substation(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !idRe.MatchString(id) {
		http.Error(w, "bad id", http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	p := map[string]string{"id": id}
	series, err := s.query(ctx, `
		SELECT toUnixTimestamp64Milli(window_start) AS ts, round(sum(import_kw), 2) AS import_kw,
		       round(sum(export_kw), 2) AS export_kw, round(sum(solar_kw), 2) AS solar_kw,
		       round(sum(gross_load_kw), 2) AS load_kw, sum(meter_readings) AS readings, max(revision) AS max_revision
		FROM tarang.transformer_1m FINAL
		WHERE substation_id = {id:String} AND window_start >= now() - INTERVAL 3 HOUR
		  AND window_start <= now() - INTERVAL 75 SECOND
		GROUP BY window_start ORDER BY window_start`, p, 5*time.Second)
	if err != nil {
		s.reply(w, nil, err)
		return
	}
	pmu, err := s.query(ctx, `
		SELECT toUnixTimestamp64Milli(window_start) AS ts, freq_avg AS f, voltage_pu_min AS vmin, voltage_pu_avg AS v
		FROM tarang.phasor_1s FINAL WHERE substation_id = {id:String} AND window_start >= now() - INTERVAL 5 MINUTE
		ORDER BY window_start`, p, time.Second)
	if err != nil {
		s.reply(w, nil, err)
		return
	}
	dts, err := s.query(ctx, `
		SELECT t.transformer_id AS id, any(a.kva) AS kva, round(sum(t.gross_load_kw), 1) AS load_kw,
		       round(sum(t.solar_kw), 1) AS solar_kw, round(sum(t.ev_kw), 1) AS ev_kw, sum(t.meter_readings) AS readings,
		       max(t.revision) AS revision,
		       round(100 * sum(t.import_kw - t.export_kw + t.ev_kw) / (any(a.kva) * 0.9), 1) AS loading_pct,
		       round(min(t.min_voltage_v), 1) AS min_v, round(max(t.max_voltage_v), 1) AS max_v
		FROM tarang.transformer_1m AS t FINAL
		LEFT JOIN (SELECT id, kva FROM tarang.assets FINAL WHERE entity_type = 'transformer') AS a ON a.id = t.transformer_id
		WHERE t.substation_id = {id:String} AND t.window_start = `+closedMinute+`
		GROUP BY t.transformer_id ORDER BY loading_pct DESC`, p, 5*time.Second)
	if err != nil {
		s.reply(w, nil, err)
		return
	}
	info, err := s.query(ctx, `SELECT id, name, city, lat, lon, nominal_kv FROM tarang.assets FINAL WHERE id = {id:String}`, p, time.Minute)
	s.reply(w, map[string]any{"info": first(info), "series": series, "pmu": pmu, "transformers": dts}, err)
}

func (s *server) events(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.query(r.Context(), `
		SELECT event_id, type, severity, entity_type, entity_id, substation_id, substation_name, city, lat, lon,
		       toUnixTimestamp64Milli(start_time) AS start_ms, toUnixTimestamp64Milli(trigger_time) AS trigger_ms,
		       toUnixTimestamp64Milli(detected_time) AS detected_ms, value, detail,
		       event_id IN (SELECT event_id FROM tarang.event_acks) AS acked
		FROM tarang.events FINAL ORDER BY detected_time DESC LIMIT {limit:UInt32}`,
		map[string]string{"limit": strconv.Itoa(limit)}, 2*time.Second)
	s.reply(w, rows, err)
}

func (s *server) ev(w http.ResponseWriter, r *http.Request) {
	rows, err := s.query(r.Context(), `
		SELECT a.site_type AS site_type, count() AS sessions, round(sum(e.energy_kwh), 1) AS energy_kwh,
		       round(avg(e.energy_kwh), 2) AS avg_kwh,
		       round(avg(dateDiff('second', e.start_time, e.end_time)) / 60, 1) AS avg_minutes,
		       round(max(e.peak_kw), 1) AS peak_kw
		FROM tarang.ev_sessions AS e FINAL
		LEFT JOIN (SELECT id, site_type FROM tarang.assets FINAL WHERE kind = 'CHARGER') AS a ON a.id = e.charger_id
		WHERE e.end_time > now() - INTERVAL 1 HOUR
		GROUP BY site_type ORDER BY energy_kwh DESC`, nil, 10*time.Second)
	s.reply(w, rows, err)
}

// pipeline reports how the system itself is doing: freshness, latency,
// corrections, dead letters.
func (s *server) pipeline(w http.ResponseWriter, r *http.Request) {
	rows, err := s.query(r.Context(), `
		SELECT
		  (SELECT dateDiff('millisecond', max(window_start) + INTERVAL 1 MINUTE, now64(3)) FROM tarang.transformer_1m) AS minute_lag_ms,
		  (SELECT dateDiff('millisecond', max(window_start) + INTERVAL 1 SECOND, now64(3)) FROM tarang.phasor_1s) AS pmu_lag_ms,
		  (SELECT quantile(0.5)(dateDiff('millisecond', trigger_time, kafka_time)) FROM tarang.events FINAL
		    WHERE entity_type = 'substation' AND detected_time > now() - INTERVAL 1 HOUR) AS grid_alert_p50_ms,
		  (SELECT quantile(0.99)(dateDiff('millisecond', trigger_time, kafka_time)) FROM tarang.events FINAL
		    WHERE entity_type = 'substation' AND detected_time > now() - INTERVAL 1 HOUR) AS grid_alert_p99_ms,
		  (SELECT countIf(revision > 0) FROM tarang.transformer_1m FINAL WHERE window_start > now() - INTERVAL 3 HOUR) AS corrected_minutes_3h,
		  (SELECT count() FROM tarang.late_readings WHERE event_time > now() - INTERVAL 1 DAY) AS too_late_1d,
		  (SELECT count() FROM tarang.dlq WHERE received_at > now() - INTERVAL 1 DAY) AS dead_letters_1d,
		  (SELECT count() FROM tarang.labels WHERE start_time > now() - INTERVAL 1 HOUR) AS faults_injected_1h`, nil, 3*time.Second)
	if err != nil {
		s.reply(w, nil, err)
		return
	}
	byType, err := s.query(r.Context(), `
		SELECT type, count() AS n FROM tarang.events FINAL WHERE start_time > now() - INTERVAL 1 HOUR
		GROUP BY type ORDER BY n DESC`, nil, 3*time.Second)
	s.reply(w, map[string]any{"health": first(rows), "events_by_type": byType, "checkpoint": s.checkpointHealth(r.Context())}, err)
}

// ---------------------------------------------------------------- live events

func (s *server) relayEvents(ctx context.Context, brokers string) {
	for ctx.Err() == nil {
		cl, err := kgo.NewClient(kgo.SeedBrokers(brokers), kgo.ConsumeTopics(wire.TopicEvents),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
		if err != nil {
			s.log.Warn("kafka", "err", err)
			time.Sleep(3 * time.Second)
			continue
		}
		for ctx.Err() == nil {
			fetches := cl.PollFetches(ctx)
			fetches.EachError(func(t string, p int32, err error) { s.log.Warn("fetch", "topic", t, "err", err) })
			fetches.EachRecord(func(rec *kgo.Record) { s.broadcast("grid", rec.Value) })
		}
		cl.Close()
	}
}

type sseMsg struct {
	event string
	data  []byte
}

func (s *server) broadcast(event string, data []byte) {
	msg := sseMsg{event, data}
	s.mu.Lock()
	defer s.mu.Unlock()
	for c := range s.clients {
		select {
		case c <- msg:
		default: // slow client: drop rather than block everyone
		}
	}
}

func (s *server) stream(w http.ResponseWriter, r *http.Request) {
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	c := make(chan sseMsg, 64)
	s.mu.Lock()
	s.clients[c] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.clients, c)
		s.mu.Unlock()
	}()
	ping := time.NewTicker(15 * time.Second)
	defer ping.Stop()
	fmt.Fprint(w, ": connected\n\n")
	fl.Flush()
	for {
		select {
		case <-r.Context().Done():
			return
		case m := <-c:
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", m.event, m.data)
			fl.Flush()
		case <-ping.C:
			fmt.Fprint(w, ": ping\n\n")
			fl.Flush()
		}
	}
}

// transformers: the most heavily loaded distribution transformers in the state right now.
func (s *server) transformers(w http.ResponseWriter, r *http.Request) {
	rows, err := s.query(r.Context(), `
		WITH chargers AS (SELECT transformer_id, count() AS n FROM tarang.assets FINAL WHERE kind = 'CHARGER' GROUP BY transformer_id),
		caps AS (SELECT transformer_id, argMax(limit_kw, issued_at) AS limit_kw, argMax(until, issued_at) AS until
		         FROM tarang.charging_controls GROUP BY transformer_id)
		SELECT t.transformer_id AS id, t.substation_id AS substation_id, a.kva AS kva,
		       round(100 * (t.import_kw - t.export_kw + t.ev_kw) / (a.kva * 0.9), 1) AS loading_pct,
		       round(t.ev_kw, 1) AS ev_kw, round(t.min_voltage_v, 1) AS min_v, round(t.max_voltage_v, 1) AS max_v,
		       ifNull(chargers.n, 0) AS chargers,
		       if(caps.limit_kw > 0 AND caps.until > now64(3), caps.limit_kw, 0) AS cap_kw
		FROM tarang.transformer_1m AS t FINAL
		INNER JOIN (SELECT id, kva FROM tarang.assets FINAL WHERE entity_type = 'transformer') AS a ON a.id = t.transformer_id
		LEFT JOIN chargers ON chargers.transformer_id = t.transformer_id
		LEFT JOIN caps ON caps.transformer_id = t.transformer_id
		WHERE t.window_start = `+closedMinute+`
		ORDER BY loading_pct DESC LIMIT 12`, nil, 5*time.Second)
	s.reply(w, rows, err)
}

// charging: smart-charging caps in force now, and what the controller did in the last hour.
func (s *server) charging(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	active, err := s.query(ctx, `
		SELECT transformer_id, substation_id, argMax(limit_kw, issued_at) AS limit_kw,
		       argMax(loading_pct, issued_at) AS loading_pct, argMax(chargers, issued_at) AS chargers,
		       toUnixTimestamp64Milli(min(issued_at)) AS since_ms, argMax(reason, issued_at) AS reason
		FROM tarang.charging_controls
		WHERE issued_at > now() - INTERVAL 6 HOUR
		GROUP BY transformer_id, substation_id
		HAVING limit_kw > 0 AND argMax(until, issued_at) > now64(3)
		ORDER BY since_ms DESC`, nil, 2*time.Second)
	if err != nil {
		s.reply(w, nil, err)
		return
	}
	hour, err := s.query(ctx, `
		SELECT countIf(limit_kw > 0 AND reason NOT LIKE 'refresh%') AS engaged, countIf(limit_kw = 0) AS released,
		       uniqExact(transformer_id) AS transformers
		FROM tarang.charging_controls WHERE issued_at > now() - INTERVAL 1 HOUR`, nil, 5*time.Second)
	s.reply(w, map[string]any{"active": active, "last_hour": first(hour)}, err)
}

// gateways: AMI read success per data concentrator over the last hour (readings received /
// readings expected at 12 per meter per minute), worst first.
func (s *server) gateways(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	rows, err := s.query(ctx, `
		WITH meters AS (SELECT transformer_id, count() AS n FROM tarang.assets FINAL WHERE kind = 'METER' GROUP BY transformer_id),
		got AS (SELECT transformer_id, any(substation_id) AS substation_id, sum(meter_readings) AS readings, count() AS minutes
		        FROM tarang.transformer_1m FINAL
		        WHERE window_start >= now() - INTERVAL 62 MINUTE AND window_start < now() - INTERVAL 2 MINUTE
		        GROUP BY transformer_id)
		SELECT concat('DCU-', substring(meters.transformer_id, 4)) AS gateway, meters.transformer_id AS transformer_id,
		       got.substation_id AS substation_id, meters.n AS meters,
		       round(100 * least(1, ifNull(got.readings, 0) / (12 * meters.n * 60)), 2) AS read_success_pct
		FROM meters LEFT JOIN got ON got.transformer_id = meters.transformer_id
		ORDER BY read_success_pct ASC LIMIT 10`, nil, 15*time.Second)
	if err != nil {
		s.reply(w, nil, err)
		return
	}
	overall, err := s.query(ctx, `
		SELECT round(100 * least(1, (SELECT sum(meter_readings) FROM tarang.transformer_1m FINAL
		         WHERE window_start >= now() - INTERVAL 62 MINUTE AND window_start < now() - INTERVAL 2 MINUTE)
		       / (12 * 60 * (SELECT count() FROM tarang.assets FINAL WHERE kind = 'METER'))), 2) AS read_success_pct`, nil, 15*time.Second)
	s.reply(w, map[string]any{"worst": rows, "overall": first(overall)}, err)
}

var ackIDRe = regexp.MustCompile(`^[0-9a-f]{24}$`)

// ack records that an operator has seen an event.
func (s *server) ack(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !ackIDRe.MatchString(id) {
		http.Error(w, "bad event id", http.StatusBadRequest)
		return
	}
	var body struct {
		By   string `json:"by"`
		Note string `json:"note"`
	}
	_ = json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body)
	if body.By == "" {
		body.By = "operator"
	}
	_, err := s.query(r.Context(), `INSERT INTO tarang.event_acks SELECT {id:String}, now64(3), {by:String}, {note:String}`,
		map[string]string{"id": id, "by": body.By, "note": body.Note}, 0)
	s.reply(w, map[string]any{"event_id": id, "acked": err == nil}, err)
}

// outages: customers without power right now. A substation outage event is "active" until the
// substation's PMU voltage is back above 0.9 pu; every meter behind it counts as affected.
func (s *server) outages(w http.ResponseWriter, r *http.Request) {
	rows, err := s.query(r.Context(), `
		WITH out AS (
		    SELECT entity_id AS substation_id, any(substation_name) AS name, toUnixTimestamp64Milli(max(start_time)) AS since_ms
		    FROM tarang.events FINAL WHERE type = 'SUBSTATION_OUTAGE' AND start_time > now() - INTERVAL 6 HOUR
		    GROUP BY entity_id),
		live AS (SELECT substation_id, argMax(voltage_pu_avg, window_start) AS v FROM tarang.phasor_1s
		         WHERE window_start > now() - INTERVAL 20 SECOND GROUP BY substation_id),
		meters AS (SELECT substation_id, count() AS n FROM tarang.assets FINAL WHERE kind = 'METER' GROUP BY substation_id)
		SELECT out.substation_id AS substation_id, out.name AS name, out.since_ms AS since_ms, meters.n AS customers
		FROM out INNER JOIN live ON live.substation_id = out.substation_id
		LEFT JOIN meters ON meters.substation_id = out.substation_id
		WHERE live.v < 0.9 ORDER BY since_ms`, nil, 2*time.Second)
	if err != nil {
		s.reply(w, nil, err)
		return
	}
	total := 0.0
	for _, x := range rows {
		if v, ok := x["customers"].(float64); ok {
			total += v
		}
	}
	s.reply(w, map[string]any{"customers_affected": total, "outages": rows}, nil)
}

// forecast: state load for the next 30 minutes with Holt's linear exponential smoothing on the
// last 3 hours of closed minutes, plus the method's own 15-minute-ahead error on that history
// (a backtest), so the forecast comes with an honest accuracy figure.
func (s *server) forecast(w http.ResponseWriter, r *http.Request) {
	rows, err := s.query(r.Context(), `
		SELECT toUnixTimestamp64Milli(window_start) AS ts, sum(gross_load_kw) / 1000 AS mw
		FROM tarang.transformer_1m FINAL
		WHERE window_start >= now() - INTERVAL 3 HOUR AND window_start <= now() - INTERVAL 75 SECOND
		GROUP BY window_start ORDER BY window_start`, nil, 10*time.Second)
	if err != nil {
		s.reply(w, nil, err)
		return
	}
	ys := make([]float64, 0, len(rows))
	var lastTS float64
	for _, x := range rows {
		ys = append(ys, x["mw"].(float64))
		lastTS = x["ts"].(float64)
	}
	const alpha, beta, horizon, h15 = 0.3, 0.05, 30, 15
	if len(ys) < 20 {
		s.reply(w, map[string]any{"points": []any{}, "mape_15m_pct": nil, "note": "needs 20 minutes of history"}, nil)
		return
	}
	level, trend := ys[0], ys[1]-ys[0]
	var absPct float64
	var n int
	preds := map[int]float64{} // index -> 15-min-ahead forecast made at index-15
	for i := 1; i < len(ys); i++ {
		if p, ok := preds[i]; ok && ys[i] > 0 {
			absPct += math.Abs(p-ys[i]) / ys[i]
			n++
		}
		prev := level
		level = alpha*ys[i] + (1-alpha)*(level+trend)
		trend = beta*(level-prev) + (1-beta)*trend
		preds[i+h15] = level + h15*trend
	}
	pts := make([]map[string]any, 0, horizon)
	for h := 1; h <= horizon; h++ {
		pts = append(pts, map[string]any{"ts": lastTS + float64(h)*60_000, "forecast_mw": math.Round((level+float64(h)*trend)*1000) / 1000})
	}
	var mape any
	if n > 0 {
		mape = math.Round(10000*absPct/float64(n)) / 100
	}
	s.reply(w, map[string]any{"points": pts, "mape_15m_pct": mape, "method": "Holt linear smoothing, alpha 0.3, beta 0.05"}, nil)
}

// eventsCSV: the alert log as CSV, for reports.
func (s *server) eventsCSV(w http.ResponseWriter, r *http.Request) {
	rows, err := s.query(r.Context(), `
		SELECT event_id, type, severity, entity_type, entity_id, substation_id, substation_name,
		       toString(start_time) AS start_s, toString(detected_time) AS detected_s, value, detail,
		       event_id IN (SELECT event_id FROM tarang.event_acks) AS acknowledged
		FROM tarang.events FINAL WHERE start_time > now() - INTERVAL 24 HOUR ORDER BY start_time`, nil, 0)
	// Aliased apart from the columns: in ClickHouse an alias named like a column replaces it in
	// WHERE too, which compared a String with a DateTime and made this endpoint return 502.
	if err != nil {
		s.reply(w, nil, err)
		return
	}
	w.Header().Set("Content-Type", "text/csv")
	w.Header().Set("Content-Disposition", `attachment; filename="tarang-events-24h.csv"`)
	cw := csv.NewWriter(w)
	cols := []string{"event_id", "type", "severity", "entity_type", "entity_id", "substation_id", "substation_name",
		"start_time", "detected_time", "value", "detail", "acknowledged"}
	_ = cw.Write(cols)
	key := map[string]string{"start_time": "start_s", "detected_time": "detected_s"}
	for _, x := range rows {
		rec := make([]string, len(cols))
		for i, c := range cols {
			if k, ok := key[c]; ok {
				c = k
			}
			rec[i] = fmt.Sprint(x[c])
		}
		_ = cw.Write(rec)
	}
	cw.Flush()
}

// publicChargers: every public EV charging station in South India we know of, plus where the
// data came from and when it was last refreshed. The page computes the nearest stations in the
// browser, so the user's location never reaches this server.
func (s *server) publicChargers(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	rows, err := s.query(ctx, `
		SELECT id, source, name, operator, lat, lon, state, address, connectors, max_power_kw, points, dc, vehicles,
		       battery_swapping, access, fee, opening_hours, payment, phone, website, status, last_verified, matched_id
		FROM tarang.public_chargers FINAL
		WHERE updated_at >= (SELECT max(updated_at) FROM tarang.public_chargers) - INTERVAL 1 DAY
		ORDER BY state, name`, nil, time.Minute)
	if err != nil {
		s.reply(w, nil, err)
		return
	}
	meta, err := s.query(ctx, `
		SELECT source, max(run_at) AS last_run, argMax(error, run_at) AS last_error, sum(stations) AS stations
		FROM (SELECT * FROM tarang.public_charger_runs WHERE run_at >= (SELECT max(run_at) FROM tarang.public_charger_runs) - INTERVAL 1 HOUR)
		GROUP BY source`, nil, time.Minute)
	s.reply(w, map[string]any{"stations": rows, "sources": meta,
		"live_availability": "not published openly by Indian charge-point operators; shown data is location and specifications"}, err)
}
