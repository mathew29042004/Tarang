package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
)

// Community check-ins: drivers report whether a charger works, is busy or broken, and how long
// they waited. Indian operators do not publish live occupancy openly, so recent reports from
// drivers (as on PlugShare) are the honest source of "live" status.

var stationIDRe = regexp.MustCompile(`^(osm:(node|way|relation)/\d{1,12}|ocm:\d{1,10})$`)

var checkinStatuses = map[string]bool{"working": true, "broken": true, "busy": true, "waiting": true}

type rateLimiter struct {
	mu   sync.Mutex
	last map[string]time.Time
}

var checkinLimiter = &rateLimiter{last: map[string]time.Time{}}

// allow permits one check-in per client per station every 3 minutes.
func (r *rateLimiter) allow(key string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	if t, ok := r.last[key]; ok && now.Sub(t) < 3*time.Minute {
		return false
	}
	r.last[key] = now
	if len(r.last) > 50_000 { // forget old entries
		for k, t := range r.last {
			if now.Sub(t) > time.Hour {
				delete(r.last, k)
			}
		}
	}
	return true
}

// forget undoes allow, for a check-in that was not recorded (the broker refused it), so the
// driver can retry at once instead of waiting three minutes.
func (r *rateLimiter) forget(key string) {
	r.mu.Lock()
	delete(r.last, key)
	r.mu.Unlock()
}

var checkinSalt = func() string {
	if v := os.Getenv("CHECKIN_SALT"); v != "" {
		return v
	}
	return strconv.FormatInt(time.Now().UnixNano(), 36) // per-process: hashes are not linkable across restarts
}()

func clientKey(r *http.Request) string {
	ip, _, _ := net.SplitHostPort(r.RemoteAddr)
	h := sha256.Sum256([]byte(checkinSalt + "|" + ip + "|" + r.UserAgent()))
	return hex.EncodeToString(h[:8])
}

func clean(s string, max int) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, strings.TrimSpace(s))
	if len([]rune(s)) > max {
		s = string([]rune(s)[:max])
	}
	return s
}

func (s *server) chargerCheckin(w http.ResponseWriter, r *http.Request) {
	var b struct {
		StationID string `json:"station_id"`
		Status    string `json:"status"`
		WaitMin   int    `json:"wait_min"`
		Connector string `json:"connector"`
		Comment   string `json:"comment"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 8192)).Decode(&b); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if !(stationIDRe.MatchString(b.StationID) || benchIDRe.MatchString(b.StationID)) || !checkinStatuses[b.Status] {
		http.Error(w, "unknown station or status", http.StatusBadRequest)
		return
	}
	if b.WaitMin < 0 || b.WaitMin > 600 {
		b.WaitMin = 0
	}
	loc, known := s.comm.location(b.StationID)
	if !known {
		http.Error(w, "unknown station", http.StatusBadRequest)
		return
	}
	client := clientKey(r)
	limitKey := client + "|" + b.StationID
	if !checkinLimiter.allow(limitKey) {
		http.Error(w, "one check-in per station every 3 minutes", http.StatusTooManyRequests)
		return
	}
	src := "web"
	if benchIDRe.MatchString(b.StationID) {
		src = "bench"
	}
	ev := checkinEvent{CheckinID: newID(), StationID: b.StationID, Status: b.Status, WaitMin: b.WaitMin,
		Connector: clean(b.Connector, 40), Comment: clean(b.Comment, 280), Client: client,
		TsMs: time.Now().UnixMilli(), Lat: loc[0], Lon: loc[1], Source: src}
	if err := s.comm.publish(r.Context(), ev); err != nil {
		checkinLimiter.forget(limitKey)
		s.reply(w, nil, err)
		return
	}
	s.reply(w, map[string]any{"ok": true, "checkin_id": ev.CheckinID}, nil)
}

func (s *server) chargerDetail(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("id")
	if !stationIDRe.MatchString(id) {
		http.Error(w, "bad station id", http.StatusBadRequest)
		return
	}
	p := map[string]string{"id": id}
	checkins, err := s.query(r.Context(), `
		SELECT status, wait_min, connector, comment, toUnixTimestamp64Milli(created_at) AS at_ms
		FROM tarang.charger_checkins WHERE station_id = {id:String} ORDER BY created_at DESC LIMIT 20`, p, 0)
	if err != nil {
		s.reply(w, nil, err)
		return
	}
	nearby, err := s.query(r.Context(), `
		SELECT category, name, distance_m FROM tarang.charger_nearby FINAL
		WHERE station_id = {id:String} ORDER BY distance_m LIMIT 40`, p, time.Minute)
	s.reply(w, map[string]any{"checkins": checkins, "nearby": nearby}, err)
}

func (s *server) chargingDeserts(w http.ResponseWriter, r *http.Request) {
	rows, err := s.query(r.Context(), `
		SELECT lat, lon, state, round(km_to_dc, 1) AS km_to_dc, round(km_to_any, 1) AS km_to_any
		FROM tarang.charging_deserts FINAL
		WHERE updated_at >= (SELECT max(updated_at) FROM tarang.charging_deserts) - INTERVAL 1 DAY`, nil, 10*time.Minute)
	s.reply(w, rows, err)
}
