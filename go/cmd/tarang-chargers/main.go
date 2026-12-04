// tarang-chargers loads the public EV charging stations of South India into ClickHouse and
// refreshes them on a schedule.
//
// Sources:
//   - OpenStreetMap through the Overpass API (amenity=charging_station), always on, no key;
//   - Open Charge Map, when OCM_API_KEY is set (a free key from openchargemap.org).
//
// Both describe where a station is and what it offers (operator, connectors, power, hours,
// fees). Neither carries live occupancy: in India that stays inside the operators' own apps
// and roaming APIs, so the UI says so instead of pretending.
package main

import (
	"bytes"
	"context"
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
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// States of South India by ISO 3166-2 code (Telangana is tagged IN-TG or the older IN-TS).
var states = []struct{ code, name string }{
	{"IN-TN", "Tamil Nadu"}, {"IN-KL", "Kerala"}, {"IN-KA", "Karnataka"}, {"IN-AP", "Andhra Pradesh"},
	{"IN-TG|IN-TS", "Telangana"}, {"IN-PY", "Puducherry"}, {"IN-LD", "Lakshadweep"},
}

type Connector struct {
	Type    string  `json:"type"`
	PowerKW float64 `json:"power_kw"`
	Count   int     `json:"count"`
}

type Station struct {
	ID           string      `json:"id"`
	Source       string      `json:"source"`
	Name         string      `json:"name"`
	Operator     string      `json:"operator"`
	Lat          float64     `json:"lat"`
	Lon          float64     `json:"lon"`
	State        string      `json:"state"`
	Address      string      `json:"address"`
	Connectors   []Connector `json:"-"`
	ConnJSON     string      `json:"connectors"`
	MaxPowerKW   float64     `json:"max_power_kw"`
	Points       int         `json:"points"`
	DC           uint8       `json:"dc"`
	Vehicles     string      `json:"vehicles"`
	Swapping     uint8       `json:"battery_swapping"`
	Access       string      `json:"access"`
	Fee          string      `json:"fee"`
	Hours        string      `json:"opening_hours"`
	Payment      string      `json:"payment"`
	Phone        string      `json:"phone"`
	Website      string      `json:"website"`
	Status       string      `json:"status"`
	LastVerified string      `json:"last_verified"`
	MatchedID    string      `json:"matched_id"` // the Open Charge Map id merged into an OSM station
	UpdatedAt    int64       `json:"updated_at_ms"`
}

func main() {
	var (
		ch       = flag.String("clickhouse", "http://localhost:8123", "ClickHouse HTTP endpoint")
		chUser   = flag.String("ch-user", "tarang", "ClickHouse user")
		chPass   = flag.String("ch-password", "tarang", "ClickHouse password")
		overpass = flag.String("overpass", "https://overpass-api.de/api/interpreter,https://overpass.kumi.systems/api/interpreter", "Overpass endpoints, tried in order")
		every    = flag.Duration("every", 24*time.Hour, "refresh interval (0 = run once); Geofabrik rebuilds the extract daily")
		extract  = flag.String("extract", "https://download.geofabrik.de/asia/india/southern-zone-latest.osm.pbf", "OpenStreetMap extract to use (empty = Overpass only)")
		dataDir  = flag.String("data", "/data", "where the extract and intermediate files are kept")
		bounds   = flag.Bool("boundaries", false, "assign states from admin boundary polygons (osmium needs ~2 GB for the referenced ways and nodes); otherwise nearest town")
	)
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	c := &client{http: &http.Client{Timeout: 4 * time.Minute}, ch: *ch, user: *chUser, pass: *chPass, log: log, boundaries: *bounds}

	for {
		c.refresh(ctx, strings.Split(*overpass, ","), os.Getenv("OCM_API_KEY"), *extract, *dataDir)
		if *every == 0 {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(*every):
		}
	}
}

type client struct {
	http           *http.Client
	ch, user, pass string
	log            *slog.Logger
	boundaries     bool // state polygons from admin boundaries (needs ~2 GB for osmium)
}

func (c *client) refresh(ctx context.Context, overpass []string, ocmKey, extractURL, dataDir string) {
	now := time.Now().UnixMilli()
	if extractURL != "" {
		stations, nearby, deserts, err := c.fromExtract(ctx, extractURL, dataDir, now)
		c.recordRun(ctx, "openstreetmap", "South India (Geofabrik extract)", len(stations), err)
		if err == nil && len(stations) > 0 {
			stations = c.withOCM(ctx, ocmKey, stations, now)
			if err := c.insert(ctx, stations); err != nil {
				c.log.Error("insert", "err", err)
				return
			}
			c.history(ctx, now)
			c.insertRows(ctx, "charger_nearby", nearby,
				`station_id, category, name, distance_m, now64(3)`, `station_id String, category String, name String, distance_m UInt16`)
			c.insertRows(ctx, "charging_deserts", deserts,
				`lat, lon, state, km_to_dc, km_to_any, now64(3)`, `lat Float64, lon Float64, state String, km_to_dc Float64, km_to_any Float64`)
			c.log.Info("chargers refreshed from extract", "stations", len(stations), "nearby", len(nearby), "desert_cells", len(deserts))
			return
		}
		c.log.Warn("extract path failed; falling back to Overpass", "err", err)
	}
	// One query for the whole region: the reliable way to get every station from the shared
	// Overpass servers. Per-state area queries are heavier and get rate limited; they only
	// confirm which state a station is in, and a nearest-city lookup covers any they miss.
	region, rerr := c.fromOSM(ctx, overpass, "", "", now)
	c.recordRun(ctx, "openstreetmap", "South India (region query)", len(region), rerr)
	stateOf := map[string]string{}
	failed := map[string]bool{}
	var perState []Station
	for _, st := range states {
		time.Sleep(10 * time.Second) // be polite to the shared Overpass servers
		got, err := c.fromOSM(ctx, overpass, st.code, st.name, now)
		c.recordRun(ctx, "openstreetmap", st.name, len(got), err)
		if err != nil {
			failed[st.name] = true
			c.log.Warn("overpass state query failed; nearest-town fallback", "state", st.name, "err", err)
		}
		for _, x := range got {
			stateOf[x.ID] = st.name
		}
		perState = append(perState, got...)
	}
	var all []Station
	if rerr == nil {
		for _, x := range region {
			if st, ok := stateOf[x.ID]; ok {
				x.State = st
				all = append(all, x)
				continue
			}
			// Not returned by any state query that worked. Keep it only if it is near a town of a
			// state whose query failed; otherwise it lies outside South India (the box also
			// covers parts of Goa, Maharashtra and Odisha).
			if st, dist := nearestState(x.Lat, x.Lon); failed[st] && dist < 150_000 {
				x.State = st
				all = append(all, x)
			}
		}
	} else {
		all = perState
	}
	all = c.withOCM(ctx, ocmKey, all, now)
	if err := c.insert(ctx, all); err != nil {
		c.log.Error("insert", "err", err)
		return
	}
	c.history(ctx, now)
	c.log.Info("chargers refreshed", "stations", len(all))
}

// ------------------------------------------------------------------ OpenStreetMap

type osmElement struct {
	Type   string                      `json:"type"`
	ID     int64                       `json:"id"`
	Lat    float64                     `json:"lat"`
	Lon    float64                     `json:"lon"`
	Center *struct{ Lat, Lon float64 } `json:"center"`
	Tags   map[string]string           `json:"tags"`
}

// fromOSM queries one state (iso set) or, with iso empty, the whole South India bounding box.
func (c *client) fromOSM(ctx context.Context, endpoints []string, iso, state string, now int64) ([]Station, error) {
	q := fmt.Sprintf(`[out:json][timeout:170];area["ISO3166-2"~"^(%s)$"]->.a;`+
		`(node["amenity"="charging_station"](area.a);way["amenity"="charging_station"](area.a););out center tags;`, iso)
	if iso == "" {
		q = `[out:json][timeout:170];(node["amenity"="charging_station"](8.0,72.0,19.95,84.8);` +
			`way["amenity"="charging_station"](8.0,72.0,19.95,84.8););out center tags;`
	}
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		for _, ep := range endpoints {
			body, err := c.post(ctx, ep, url.Values{"data": {q}})
			if err != nil {
				lastErr = err
				continue
			}
			var resp struct{ Elements []osmElement }
			if err := json.Unmarshal(body, &resp); err != nil {
				lastErr = fmt.Errorf("%s: not JSON (rate limited?)", ep)
				continue
			}
			out := make([]Station, 0, len(resp.Elements))
			for _, e := range resp.Elements {
				out = append(out, osmStation(e, state, now))
			}
			return out, nil
		}
		time.Sleep(time.Duration(20*(attempt+1)) * time.Second)
	}
	return nil, lastErr
}

var socketRe = regexp.MustCompile(`^socket:([a-z0-9_]+)$`)

// Display names for OSM socket keys.
var socketNames = map[string]string{
	"type2_combo": "CCS2", "type2": "Type 2", "type2_cable": "Type 2 (tethered)", "chademo": "CHAdeMO",
	"type1": "Type 1", "type1_combo": "CCS1", "gb_dc": "GB/T DC", "gb_ac": "GB/T AC", "type7": "Bharat AC-001",
	"schuko": "Domestic 3-pin", "bs1363": "Domestic 3-pin", "cee_blue": "Industrial 16A", "tesla_supercharger": "Tesla",
	"nacs": "NACS",
}

var dcSockets = map[string]bool{"type2_combo": true, "chademo": true, "type1_combo": true, "gb_dc": true, "tesla_supercharger": true}

func osmStation(e osmElement, state string, now int64) Station {
	t := e.Tags
	lat, lon := e.Lat, e.Lon
	if e.Center != nil {
		lat, lon = e.Center.Lat, e.Center.Lon
	}
	s := Station{
		ID: fmt.Sprintf("osm:%s/%d", e.Type, e.ID), Source: "OpenStreetMap", Lat: lat, Lon: lon, State: state,
		Name: first(t["name:en"], t["name"], t["brand"], t["operator"]), Operator: first(t["operator"], t["brand"], t["network"]),
		Access: t["access"], Fee: t["fee"], Hours: t["opening_hours"], Phone: first(t["phone"], t["contact:phone"], t["contact:mobile"]),
		Website: first(t["website"], t["contact:website"]), LastVerified: first(t["check_date"], t["survey:date"]), UpdatedAt: now,
	}
	if t["fee"] == "yes" && t["charge"] != "" {
		s.Fee = "yes: " + t["charge"]
	}
	s.Points, _ = strconv.Atoi(t["capacity"])
	var addr []string
	for _, k := range []string{"addr:housenumber", "addr:street", "addr:place", "addr:suburb", "addr:city", "addr:district", "addr:postcode"} {
		if v := t[k]; v != "" {
			addr = append(addr, v)
		}
	}
	s.Address = first(t["addr:full"], strings.Join(addr, ", "))
	var pay []string
	for k, v := range t {
		if strings.HasPrefix(k, "payment:") && v == "yes" {
			pay = append(pay, strings.TrimPrefix(k, "payment:"))
		}
	}
	sort.Strings(pay)
	s.Payment = strings.Join(pay, ", ")
	var veh []string
	for _, k := range []string{"motorcar", "motorcycle", "scooter", "bicycle", "truck", "bus"} {
		if t[k] == "yes" || t[k] == "designated" {
			veh = append(veh, k)
		}
	}
	s.Vehicles = strings.Join(veh, ", ")
	if t["charging_station:battery_swapping"] == "yes" || strings.Contains(strings.ToLower(s.Operator), "swap") {
		s.Swapping = 1
	}
	for k, v := range t {
		m := socketRe.FindStringSubmatch(k)
		if m == nil {
			continue
		}
		n, err := strconv.Atoi(v)
		if err != nil {
			n = 1 // "yes"
		}
		name := socketNames[m[1]]
		if name == "" {
			name = strings.ReplaceAll(m[1], "_", " ")
		}
		cn := Connector{Type: name, Count: n, PowerKW: parseKW(t["socket:"+m[1]+":output"])}
		s.Connectors = append(s.Connectors, cn)
		if dcSockets[m[1]] {
			s.DC = 1
		}
	}
	if s.Points == 0 {
		for _, cn := range s.Connectors {
			s.Points += cn.Count
		}
	}
	return finish(s)
}

func parseKW(v string) float64 {
	v = strings.ToLower(strings.TrimSpace(v))
	fields := strings.Fields(strings.TrimSuffix(strings.TrimSuffix(v, "kw"), "w"))
	if len(fields) == 0 {
		return 0
	}
	f, err := strconv.ParseFloat(strings.TrimSuffix(fields[0], "kw"), 64)
	if err != nil {
		return 0
	}
	if strings.Contains(v, "w") && !strings.Contains(v, "kw") && f > 500 {
		f /= 1000
	}
	return f
}

// ------------------------------------------------------------------ Open Charge Map

const ocmURL = "https://api.openchargemap.io/v3/poi?output=json&countrycode=IN&maxresults=10000&compact=false&verbose=false" +
	"&boundingbox=(8.0,72.0),(19.95,84.8)"

// withOCM fetches Open Charge Map (when a key is set) and conflates it into the OSM stations.
// On any OCM failure the OSM stations are returned unchanged, and the failure is recorded.
func (c *client) withOCM(ctx context.Context, key string, osm []Station, now int64) []Station {
	if key == "" {
		return osm
	}
	got, err := c.fromOCM(ctx, key, now)
	if err != nil {
		c.recordRun(ctx, "openchargemap", "South India", 0, err)
		c.log.Warn("open charge map failed; OpenStreetMap only", "err", err)
		return osm
	}
	in, outside := inRegion(got)
	out, st := conflate(osm, in)
	st.OutsideRegion = outside
	scope := fmt.Sprintf("South India: %d fetched, %d outside, %d matched to OSM, %d OCM duplicates, %d OCM-only; "+
		"filled power %d, connectors %d, operator %d", len(got), outside, st.Matched, st.OCMDuplicates, st.OCMOnly,
		st.EnrichedPower, st.EnrichedConnectors, st.EnrichedOperator)
	c.recordRun(ctx, "openchargemap", scope, len(got), nil)
	c.log.Info("open charge map conflated", "fetched", len(got), "outside", outside, "matched", st.Matched,
		"duplicates", st.OCMDuplicates, "ocm_only", st.OCMOnly, "filled_power", st.EnrichedPower)
	return out
}

// inRegion assigns each OCM station its state from the nearest town (OCM's StateOrProvince is free
// text: "TN", "Tamilnadu", "Bangalore", blank) and drops those nearest a town outside South India:
// the bounding box also covers Goa and parts of Maharashtra, Odisha and Chhattisgarh.
func inRegion(in []Station) ([]Station, int) {
	out := make([]Station, 0, len(in))
	for _, s := range in {
		st, d := nearestState(s.Lat, s.Lon)
		if st == "" || d > 250_000 || s.Lat == 0 {
			continue
		}
		s.State = st
		out = append(out, s)
	}
	return out, len(in) - len(out)
}

// getRetry GETs with up to 4 attempts on network errors, 429 and 5xx, backing off 2, 4, 8 s (or
// the server's Retry-After, capped at 60 s).
func (c *client) getRetry(ctx context.Context, u string, hdr map[string]string) ([]byte, error) {
	var last error
	for attempt := 0; attempt < 4; attempt++ {
		if attempt > 0 {
			wait := time.Duration(1<<attempt) * time.Second
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(wait):
			}
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		resp, err := c.http.Do(req)
		if err != nil {
			last = err
			continue
		}
		body, rerr := io.ReadAll(resp.Body)
		resp.Body.Close()
		switch {
		case resp.StatusCode == http.StatusOK && rerr == nil:
			return body, nil
		case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 || rerr != nil:
			last = fmt.Errorf("%d: %.200s", resp.StatusCode, body)
			if ra, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && ra > 0 {
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(time.Duration(min(ra, 60)) * time.Second):
				}
			}
		default: // 4xx other than 429 (bad key) will not get better
			return nil, fmt.Errorf("%d: %.200s", resp.StatusCode, body)
		}
	}
	return nil, last
}

func (c *client) fromOCM(ctx context.Context, key string, now int64) ([]Station, error) {
	body, err := c.getRetry(ctx, ocmURL, map[string]string{"X-API-Key": key, "User-Agent": "tarang-charger-map/0.1"})
	if err != nil {
		return nil, fmt.Errorf("open charge map %w", err)
	}
	return parseOCM(body, now)
}

// parseOCM maps Open Charge Map POIs (verbose=false, compact=false JSON) to stations.
func parseOCM(body []byte, now int64) ([]Station, error) {
	var pois []struct {
		ID                   int64
		UsageCost            string
		NumberOfPoints       int
		DateLastVerified     string
		DateLastStatusUpdate string
		StatusType           *struct{ Title string }
		OperatorInfo         *struct{ Title, WebsiteURL, PhonePrimaryContact string }
		AddressInfo          struct {
			Title, AddressLine1, AddressLine2, Town, StateOrProvince, Postcode string
			Latitude, Longitude                                                float64
		}
		Connections []struct {
			ConnectionType *struct{ Title string }
			CurrentType    *struct{ Title string }
			PowerKW        float64
			Quantity       int
		}
	}
	if err := json.Unmarshal(body, &pois); err != nil {
		return nil, err
	}
	out := make([]Station, 0, len(pois))
	for _, p := range pois {
		a := p.AddressInfo
		s := Station{
			ID: fmt.Sprintf("ocm:%d", p.ID), Source: "Open Charge Map", Name: a.Title, Lat: a.Latitude, Lon: a.Longitude,
			State: a.StateOrProvince, Fee: p.UsageCost, Points: p.NumberOfPoints, UpdatedAt: now,
			LastVerified: first(dateOnly(p.DateLastVerified), dateOnly(p.DateLastStatusUpdate)),
		}
		var addr []string
		for _, v := range []string{a.AddressLine1, a.AddressLine2, a.Town, a.Postcode} {
			if v != "" {
				addr = append(addr, v)
			}
		}
		s.Address = strings.Join(addr, ", ")
		if p.OperatorInfo != nil && !strings.Contains(p.OperatorInfo.Title, "Unknown") {
			s.Operator, s.Website, s.Phone = p.OperatorInfo.Title, p.OperatorInfo.WebsiteURL, p.OperatorInfo.PhonePrimaryContact
		}
		if p.StatusType != nil {
			s.Status = p.StatusType.Title
		}
		for _, cn := range p.Connections {
			name := "Unknown"
			if cn.ConnectionType != nil {
				name = cn.ConnectionType.Title
			}
			q := cn.Quantity
			if q == 0 {
				q = 1
			}
			s.Connectors = append(s.Connectors, Connector{Type: name, PowerKW: cn.PowerKW, Count: q})
			if cn.CurrentType != nil && strings.Contains(cn.CurrentType.Title, "DC") {
				s.DC = 1
			}
		}
		out = append(out, finish(s))
	}
	return out, nil
}

// ------------------------------------------------------------------ shared

func finish(s Station) Station {
	for _, cn := range s.Connectors {
		s.MaxPowerKW = math.Max(s.MaxPowerKW, cn.PowerKW)
		if cn.PowerKW >= 25 {
			s.DC = 1
		}
	}
	if s.Connectors == nil {
		s.Connectors = []Connector{}
	}
	// Connectors are collected from a map of OSM tags, and Go randomises map order: without a
	// sort the same station serialised differently on every run and the SCD history recorded
	// phantom changes (docs/INCIDENTS.md #16). Fastest first, then by name.
	sort.Slice(s.Connectors, func(i, j int) bool {
		a, b := s.Connectors[i], s.Connectors[j]
		if a.PowerKW != b.PowerKW {
			return a.PowerKW > b.PowerKW
		}
		if a.Type != b.Type {
			return a.Type < b.Type
		}
		return a.Count > b.Count
	})
	b, _ := json.Marshal(s.Connectors)
	s.ConnJSON = string(b)
	if s.Name == "" {
		s.Name = "EV charging station"
	}
	return s
}

func haversineM(lat1, lon1, lat2, lon2 float64) float64 {
	const r = 6371000
	p1, p2 := lat1*math.Pi/180, lat2*math.Pi/180
	dp, dl := (lat2-lat1)*math.Pi/180, (lon2-lon1)*math.Pi/180
	a := math.Sin(dp/2)*math.Sin(dp/2) + math.Cos(p1)*math.Cos(p2)*math.Sin(dl/2)*math.Sin(dl/2)
	return 2 * r * math.Asin(math.Sqrt(a))
}

func (c *client) insert(ctx context.Context, stations []Station) error {
	if len(stations) == 0 {
		return fmt.Errorf("no stations fetched")
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, s := range stations {
		_ = enc.Encode(s)
	}
	q := `INSERT INTO tarang.public_chargers SELECT id, source, name, operator, lat, lon, state, address, connectors,
	        max_power_kw, points, dc, vehicles, battery_swapping, access, fee, opening_hours, payment, phone, website,
	        status, last_verified, fromUnixTimestamp64Milli(updated_at_ms), matched_id
	      FROM input('id String, source String, name String, operator String, lat Float64, lon Float64, state String,
	        address String, connectors String, max_power_kw Float64, points UInt16, dc UInt8, vehicles String,
	        battery_swapping UInt8, access String, fee String, opening_hours String, payment String, phone String,
	        website String, status String, last_verified String, updated_at_ms Int64, matched_id String') FORMAT JSONEachRow`
	_, err := c.chPost(ctx, q, &buf)
	return err
}

func (c *client) recordRun(ctx context.Context, source, scope string, n int, runErr error) {
	msg := ""
	if runErr != nil {
		msg = runErr.Error()
	}
	row, _ := json.Marshal(map[string]any{"source": source, "scope": scope, "stations": n, "error": msg})
	q := `INSERT INTO tarang.public_charger_runs SELECT now64(3), source, scope, stations, error
	      FROM input('source String, scope String, stations UInt32, error String') FORMAT JSONEachRow`
	if _, err := c.chPost(ctx, q, bytes.NewReader(row)); err != nil {
		c.log.Warn("record run", "err", err)
	}
}

func (c *client) chPost(ctx context.Context, query string, body io.Reader) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.ch+"/?query="+url.QueryEscape(query), body)
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth(c.user, c.pass)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("clickhouse %d: %.300s", resp.StatusCode, b)
	}
	return b, nil
}

func (c *client) post(ctx context.Context, endpoint string, form url.Values) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("User-Agent", "tarang-charger-map/0.1")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s %d", endpoint, resp.StatusCode)
	}
	return b, nil
}

func first(vs ...string) string {
	for _, v := range vs {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func dateOnly(s string) string {
	if len(s) >= 10 {
		return s[:10]
	}
	return s
}

// Major towns of South India, for assigning a state by nearest town (Open Charge Map stations,
// the Overpass fallback, and the extract when boundary polygons are off). Approximate within
// ~20 km of a state border.
var towns = []struct {
	state    string
	lat, lon float64
}{
	{"Tamil Nadu", 13.08, 80.27}, {"Tamil Nadu", 11.02, 76.96}, {"Tamil Nadu", 9.93, 78.12}, {"Tamil Nadu", 10.79, 78.70},
	{"Tamil Nadu", 11.66, 78.15}, {"Tamil Nadu", 8.71, 77.76}, {"Tamil Nadu", 12.92, 79.13}, {"Tamil Nadu", 12.74, 77.83},
	{"Tamil Nadu", 8.18, 77.41}, {"Tamil Nadu", 10.79, 79.14}, {"Tamil Nadu", 11.34, 77.72}, {"Tamil Nadu", 11.11, 77.34},
	{"Tamil Nadu", 8.76, 78.13}, {"Tamil Nadu", 10.37, 77.98}, {"Tamil Nadu", 12.83, 79.70}, {"Tamil Nadu", 11.75, 79.77},
	{"Tamil Nadu", 11.41, 76.70}, {"Tamil Nadu", 12.52, 78.21}, {"Tamil Nadu", 9.45, 77.80}, {"Tamil Nadu", 10.96, 79.38},
	{"Kerala", 8.52, 76.94}, {"Kerala", 9.93, 76.27}, {"Kerala", 11.26, 75.78}, {"Kerala", 10.53, 76.21},
	{"Kerala", 11.87, 75.37}, {"Kerala", 8.89, 76.61}, {"Kerala", 10.79, 76.65}, {"Kerala", 9.50, 76.34},
	{"Kerala", 9.59, 76.52}, {"Kerala", 11.07, 76.07}, {"Kerala", 12.50, 75.00}, {"Kerala", 10.09, 77.06},
	{"Karnataka", 12.97, 77.59}, {"Karnataka", 12.30, 76.64}, {"Karnataka", 12.91, 74.86}, {"Karnataka", 15.36, 75.12},
	{"Karnataka", 15.85, 74.50}, {"Karnataka", 17.33, 76.83}, {"Karnataka", 14.46, 75.92}, {"Karnataka", 15.14, 76.92},
	{"Karnataka", 13.93, 75.57}, {"Karnataka", 13.34, 77.10}, {"Karnataka", 13.34, 74.75}, {"Karnataka", 13.00, 76.10},
	{"Karnataka", 16.83, 75.71}, {"Karnataka", 14.23, 76.40},
	{"Andhra Pradesh", 17.69, 83.22}, {"Andhra Pradesh", 16.51, 80.65}, {"Andhra Pradesh", 16.31, 80.44},
	{"Andhra Pradesh", 14.44, 79.99}, {"Andhra Pradesh", 13.63, 79.42}, {"Andhra Pradesh", 15.83, 78.04},
	{"Andhra Pradesh", 16.99, 82.25}, {"Andhra Pradesh", 17.00, 81.80}, {"Andhra Pradesh", 14.68, 77.60},
	{"Andhra Pradesh", 14.47, 78.82}, {"Andhra Pradesh", 15.50, 80.05}, {"Andhra Pradesh", 18.30, 83.90},
	{"Andhra Pradesh", 13.22, 79.10},
	{"Telangana", 17.39, 78.49}, {"Telangana", 17.97, 79.59}, {"Telangana", 18.44, 79.13}, {"Telangana", 18.67, 78.09},
	{"Telangana", 17.25, 80.15}, {"Telangana", 16.74, 78.00}, {"Telangana", 17.05, 79.27}, {"Telangana", 19.67, 78.53},
	{"Puducherry", 11.94, 79.81}, {"Puducherry", 10.92, 79.84}, {"Puducherry", 11.70, 75.53}, {"Puducherry", 16.73, 82.21},
	{"Lakshadweep", 10.57, 72.64}, {"Lakshadweep", 11.12, 72.73}, {"Lakshadweep", 8.28, 73.05},
	{"Andaman and Nicobar Islands", 11.62, 92.73}, {"Andaman and Nicobar Islands", 13.27, 92.97},
	{"Andaman and Nicobar Islands", 12.15, 92.95}, {"Andaman and Nicobar Islands", 9.16, 92.82},
	{"Andaman and Nicobar Islands", 7.01, 93.92},
	// Outside South India but inside the bounding box: a station nearest one of these is dropped.
	{"", 15.49, 73.83}, {"", 15.28, 73.96}, {"", 15.60, 74.05}, {"", 15.90, 73.82}, // Goa, Sindhudurg
	{"", 16.70, 74.24}, {"", 16.85, 74.58}, {"", 16.99, 73.30}, {"", 17.68, 74.02}, // Kolhapur, Sangli, Ratnagiri, Satara
	{"", 17.66, 75.91}, {"", 18.40, 76.56}, {"", 18.52, 73.86}, {"", 18.75, 75.25}, // Solapur, Latur, Pune, Beed
	{"", 19.15, 77.31}, {"", 19.88, 75.34}, {"", 19.95, 79.30}, {"", 19.80, 77.60}, // Nanded, Aurangabad, Chandrapur, Hingoli
	{"", 19.31, 84.79}, {"", 18.81, 82.71}, {"", 19.17, 83.41}, {"", 18.35, 81.88}, // Berhampur, Koraput, Rayagada, Malkangiri
	{"", 19.08, 82.03}, {"", 18.39, 81.66}, {"", 19.65, 84.20}, // Jagdalpur, Sukma, Gopalpur hinterland
}

func nearestState(lat, lon float64) (string, float64) {
	best, bd := "", math.MaxFloat64
	for _, t := range towns {
		if d := haversineM(lat, lon, t.lat, t.lon); d < bd {
			best, bd = t.state, d
		}
	}
	return best, bd
}

func (c *client) insertRows(ctx context.Context, table string, rows any, selectCols, structure string) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	n := 0
	switch rs := rows.(type) {
	case []nearbyRow:
		for _, r := range rs {
			_ = enc.Encode(r)
		}
		n = len(rs)
	case []desertRow:
		for _, r := range rs {
			_ = enc.Encode(r)
		}
		n = len(rs)
	}
	if n == 0 {
		return
	}
	q := fmt.Sprintf("INSERT INTO tarang.%s SELECT %s FROM input('%s') FORMAT JSONEachRow", table, selectCols, structure)
	if _, err := c.chPost(ctx, q, &buf); err != nil {
		c.log.Warn("insert "+table, "err", err)
	}
}
