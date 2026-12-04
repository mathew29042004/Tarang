package main

// The public-charger community pipeline, API side.
//
//   POST /checkin ─► community.checkins.v1 ─► Flink: trust filter (keyed by client)
//                                                 ─► station health (keyed by station)
//                                                 ─► community.station_status.v1 (compacted)
//                                                 ─► community.alerts.v1, community.rejected.v1
//   ClickHouse reads all four topics (Kafka engine); this process relays status and alerts to
//   every open map over SSE.
//
// The API no longer writes check-ins to ClickHouse itself: Kafka is the source of truth, so the
// Flink state, the ClickHouse tables and any future consumer can be rebuilt by replaying it.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mathew29042004/tarang/go/internal/transport"
	"github.com/mathew29042004/tarang/go/internal/wire"
)

var benchIDRe = regexp.MustCompile(`^bench:\d{1,9}$`)

type community struct {
	prod     *kgo.Client
	bench    bool
	mu       sync.RWMutex
	stations map[string][2]float64 // id -> lat, lon
	loadedAt time.Time
}

func (s *server) startCommunity(ctx context.Context, brokers string) {
	c := &community{stations: map[string][2]float64{}, bench: os.Getenv("API_BENCH") == "1"}
	s.comm = c
	go func() {
		for ctx.Err() == nil {
			cl, err := kgo.NewClient(kgo.SeedBrokers(brokers), kgo.ProducerLinger(0),
				kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)))
			if err == nil {
				tctx, cancel := context.WithTimeout(ctx, 20*time.Second)
				err = transport.EnsureTopics(tctx, cl, transport.CommunityTopics(), 1, s.log)
				cancel()
			}
			if err != nil {
				s.log.Warn("community topics", "err", err)
				if cl != nil {
					cl.Close()
				}
				time.Sleep(5 * time.Second)
				continue
			}
			c.mu.Lock()
			c.prod = cl
			c.mu.Unlock()
			break
		}
		go s.relay(ctx, brokers, map[string]string{wire.TopicStationStatus: "station", wire.TopicCommunityAlert: "charger_alert"})
	}()
	go func() {
		for ctx.Err() == nil {
			if err := s.loadStations(ctx); err != nil {
				s.log.Warn("station cache", "err", err)
				time.Sleep(15 * time.Second)
				continue
			}
			select {
			case <-ctx.Done():
			case <-time.After(10 * time.Minute):
			}
		}
	}()
}

// loadStations caches every station's location: check-ins for unknown stations are refused, and
// the trust filter needs the location to spot impossible travel.
func (s *server) loadStations(ctx context.Context) error {
	rows, err := s.query(ctx, `SELECT id, lat, lon FROM tarang.public_chargers FINAL`, nil, 0)
	if err != nil {
		return err
	}
	m := make(map[string][2]float64, len(rows))
	for _, r := range rows {
		id, _ := r["id"].(string)
		lat, _ := r["lat"].(float64)
		lon, _ := r["lon"].(float64)
		m[id] = [2]float64{lat, lon}
	}
	s.comm.mu.Lock()
	s.comm.stations, s.comm.loadedAt = m, time.Now()
	s.comm.mu.Unlock()
	return nil
}

func (c *community) location(id string) ([2]float64, bool) {
	if c.bench && benchIDRe.MatchString(id) {
		// Bench stations sit on a line east of Chennai, 1 km apart, so travel checks are testable.
		n, _ := strconv.Atoi(id[len("bench:"):])
		return [2]float64{13.0, 80.3 + float64(n%1000)*0.00924}, true
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	p, ok := c.stations[id]
	return p, ok
}

type checkinEvent struct {
	CheckinID string  `json:"checkin_id"`
	StationID string  `json:"station_id"`
	Status    string  `json:"status"`
	WaitMin   int     `json:"wait_min"`
	Connector string  `json:"connector"`
	Comment   string  `json:"comment"`
	Client    string  `json:"client"`
	TsMs      int64   `json:"ts_ms"`
	Lat       float64 `json:"lat"`
	Lon       float64 `json:"lon"`
	Source    string  `json:"source"`
}

func newID() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// publish writes one check-in and waits for the broker's acknowledgement.
func (c *community) publish(ctx context.Context, ev checkinEvent) error {
	c.mu.RLock()
	prod := c.prod
	c.mu.RUnlock()
	if prod == nil {
		return errors.New("kafka not ready")
	}
	b, _ := json.Marshal(ev)
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return prod.ProduceSync(ctx, &kgo.Record{Topic: wire.TopicCheckins, Key: []byte(ev.StationID), Value: b}).FirstErr()
}

// relay forwards records from Flink's output topics to every SSE client, from the end of each
// topic (a map that opens later loads the current state over HTTP first).
func (s *server) relay(ctx context.Context, brokers string, events map[string]string) {
	topics := make([]string, 0, len(events))
	for t := range events {
		topics = append(topics, t)
	}
	for ctx.Err() == nil {
		cl, err := kgo.NewClient(kgo.SeedBrokers(brokers), kgo.ConsumeTopics(topics...),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
		if err != nil {
			time.Sleep(3 * time.Second)
			continue
		}
		for ctx.Err() == nil {
			f := cl.PollFetches(ctx)
			f.EachError(func(t string, _ int32, err error) { s.log.Warn("relay fetch", "topic", t, "err", err) })
			f.EachRecord(func(r *kgo.Record) { s.broadcast(events[r.Topic], r.Value) })
		}
		cl.Close()
	}
}

// ------------------------------------------------------------------ read side

// chargerLive: per-station health as Flink last computed it (decayed reliability, expected wait,
// outage state). ReplacingMergeTree on the version keeps the newest row per station.
func (s *server) chargerLive(w http.ResponseWriter, r *http.Request) {
	rows, err := s.query(r.Context(), `
		SELECT station_id, state, last_status, last_ms, last_wait_min, reliability, evidence,
		       round(expected_wait_min, 1) AS expected_wait_min, down_since_ms, checkins, distinct_reporters
		FROM tarang.station_status FINAL
		WHERE station_id NOT LIKE 'bench:%'`, nil, 2*time.Second)
	s.reply(w, rows, err)
}

func (s *server) chargerAlerts(w http.ResponseWriter, r *http.Request) {
	rows, err := s.query(r.Context(), `
		SELECT type, station_id, toUnixTimestamp64Milli(start_time) AS start_ms,
		       toUnixTimestamp64Milli(detected_time) AS detected_ms, value, detail
		FROM tarang.community_alerts
		WHERE station_id NOT LIKE 'bench:%'
		ORDER BY detected_time DESC LIMIT 50`, nil, 2*time.Second)
	s.reply(w, rows, err)
}

// networkHistory: the SCD Type 2 history of the station list, as changes per refresh and the
// size of the network at each refresh.
func (s *server) networkHistory(w http.ResponseWriter, r *http.Request) {
	changes, err := s.query(r.Context(), `
		SELECT toUnixTimestamp64Milli(valid_from) AS at_ms, change, count() AS n
		FROM tarang.public_chargers_history FINAL
		GROUP BY valid_from, change ORDER BY valid_from`, nil, time.Minute)
	if err != nil {
		s.reply(w, nil, err)
		return
	}
	sizes, err := s.query(r.Context(), `
		SELECT r.t AS t, toUnixTimestamp64Milli(r.t) AS at_ms,
		       countIf(h.change != 'removed' AND h.valid_from <= r.t AND h.valid_to > r.t) AS stations,
		       countIf(h.change != 'removed' AND h.valid_from <= r.t AND h.valid_to > r.t AND h.dc = 1) AS dc_stations
		FROM (SELECT DISTINCT valid_from AS t FROM tarang.public_chargers_history) AS r
		CROSS JOIN (SELECT change, valid_from, valid_to, dc FROM tarang.public_chargers_history FINAL) AS h
		GROUP BY r.t ORDER BY r.t`, nil, time.Minute)
	s.reply(w, map[string]any{"changes": changes, "sizes": sizes}, err)
}

// coverageH3: chargers per H3 hexagon (ClickHouse's built-in H3), with each cell's outline, for
// a coverage map at a chosen resolution (4: ~1,770 km², 5: ~250 km², 6: ~36 km² per cell).
func (s *server) coverageH3(w http.ResponseWriter, r *http.Request) {
	res, err := strconv.Atoi(r.URL.Query().Get("res"))
	if err != nil || res < 3 || res > 7 {
		res = 5
	}
	rows, qerr := s.query(r.Context(), `
		SELECT h3ToString(cell) AS h3, count() AS stations, countIf(dc = 1) AS dc, max(max_power_kw) AS max_kw,
		       arrayMap(p -> [round(p.2, 5), round(p.1, 5)], h3ToGeoBoundary(cell)) AS boundary
		FROM (SELECT geoToH3(lat, lon, toUInt8({res:UInt8})) AS cell, dc, max_power_kw
		      FROM tarang.public_chargers FINAL
		      WHERE updated_at >= (SELECT max(updated_at) FROM tarang.public_chargers) - INTERVAL 1 HOUR)
		GROUP BY cell
		-- Pinned: ClickHouse changed geoToH3's argument order (lon, lat -> lat, lon) between
		-- versions; with the wrong one every station lands in the Arctic (docs/INCIDENTS.md #14).
		SETTINGS geotoh3_argument_order = 'lat_lon', h3togeo_lon_lat_result_order = 0`,
		map[string]string{"res": strconv.Itoa(res)}, 10*time.Minute)
	s.reply(w, rows, qerr)
}

// communityPipeline: health of the check-in pipeline itself, measured from Kafka timestamps.
func (s *server) communityPipeline(w http.ResponseWriter, r *http.Request) {
	rows, err := s.query(r.Context(), `
		SELECT
		  (SELECT count() FROM tarang.charger_checkins WHERE created_at > now() - INTERVAL 1 DAY) AS checkins_24h,
		  (SELECT count() FROM tarang.checkins_rejected WHERE ts > now() - INTERVAL 1 DAY) AS rejected_24h,
		  (SELECT countIf(state = 'down') FROM tarang.station_status FINAL WHERE station_id NOT LIKE 'bench:%') AS down_now,
		  (SELECT count() FROM tarang.station_status FINAL WHERE station_id NOT LIKE 'bench:%') AS stations_with_reports,
		  (SELECT quantile(0.5)(dateDiff('millisecond', checkin_time, kafka_time)) FROM tarang.station_status_log
		    WHERE kafka_time > now() - INTERVAL 1 DAY) AS e2e_p50_ms,
		  (SELECT quantile(0.99)(dateDiff('millisecond', checkin_time, kafka_time)) FROM tarang.station_status_log
		    WHERE kafka_time > now() - INTERVAL 1 DAY) AS e2e_p99_ms`, nil, 5*time.Second)
	if err != nil {
		s.reply(w, nil, err)
		return
	}
	reasons, err := s.query(r.Context(), `
		SELECT reason, count() AS n FROM tarang.checkins_rejected WHERE ts > now() - INTERVAL 1 DAY
		GROUP BY reason ORDER BY n DESC`, nil, 5*time.Second)
	s.reply(w, map[string]any{"health": first(rows), "rejected_by_reason": reasons}, err)
}

// dataQuality: how complete the open station data is, per state. Most OpenStreetMap stations in
// India carry no power or connector tags, so "DC fast" is unknown for most of them; the UI shows
// this instead of presenting missing tags as missing chargers.
func (s *server) dataQuality(w http.ResponseWriter, r *http.Request) {
	cols := `count() AS stations,
		       round(100 * countIf(max_power_kw > 0) / count()) AS pct_power,
		       round(100 * countIf(connectors != '[]') / count()) AS pct_connectors,
		       round(100 * countIf(operator != '') / count()) AS pct_operator,
		       round(100 * countIf(opening_hours != '') / count()) AS pct_hours,
		       round(100 * countIf(fee != '') / count()) AS pct_fee,
		       countIf(dc = 1) AS known_dc`
	from := `FROM tarang.public_chargers FINAL
		WHERE updated_at >= (SELECT max(updated_at) FROM tarang.public_chargers) - INTERVAL 1 DAY`
	rows, err := s.query(r.Context(), `
		SELECT * FROM (SELECT state, `+cols+` `+from+` GROUP BY state ORDER BY stations DESC)
		UNION ALL
		SELECT 'All South India' AS state, `+cols+` `+from, nil, 10*time.Minute)
	s.reply(w, rows, err)
}
