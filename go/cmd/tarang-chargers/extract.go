package main

// Station, amenity and boundary extraction from a Geofabrik OpenStreetMap extract with osmium.
//
// The Overpass API's public servers ask automated users to work from extracts instead of
// querying them, and are often at capacity. One daily download of the South India extract
// (~560 MB) gives every charger mapped in OpenStreetMap, the shops and toilets around it, and
// the state boundaries, without rate limits.

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

type feature struct {
	Geometry struct {
		Type        string          `json:"type"`
		Coordinates json.RawMessage `json:"coordinates"`
	} `json:"geometry"`
	Properties map[string]any `json:"properties"`
}

// download fetches url into dst unless the local copy is already at least as new.
func (c *client) download(ctx context.Context, url, dst string) (bool, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	req.Header.Set("User-Agent", "tarang-charger-map/0.2")
	if st, err := os.Stat(dst); err == nil && st.Size() > 0 {
		req.Header.Set("If-Modified-Since", st.ModTime().UTC().Format(http.TimeFormat))
	}
	hc := &http.Client{Timeout: 2 * time.Hour}
	resp, err := hc.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotModified {
		return false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("download %s: %d", url, resp.StatusCode)
	}
	tmp := dst + ".part"
	f, err := os.Create(tmp)
	if err != nil {
		return false, err
	}
	if _, err := io.Copy(f, resp.Body); err != nil {
		f.Close()
		return false, err
	}
	f.Close()
	if t, err := http.ParseTime(resp.Header.Get("Last-Modified")); err == nil {
		_ = os.Chtimes(tmp, t, t)
	}
	return true, os.Rename(tmp, dst)
}

func osmium(ctx context.Context, args ...string) error {
	cmd := exec.CommandContext(ctx, "osmium", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("osmium %s: %v: %s", args[0], err, strings.TrimSpace(string(out)))
	}
	return nil
}

// filterExport keeps objects matching the expressions and writes them as GeoJSON features.
// filterExport keeps the objects matching exprs and exports them as GeoJSON features.
//
// nodesOnly adds --omit-referenced: no second pass for the nodes of matched ways, so osmium needs
// no ID sets. Those sets scale with the spread of OSM ids rather than the number of matches, and
// for this extract they reached ~1.6 GB and were OOM-killed (docs/INCIDENTS.md #15).
func filterExport(ctx context.Context, src, name string, nodesOnly bool, exprs ...string) ([]feature, error) {
	dir := filepath.Dir(src)
	pbf := filepath.Join(dir, name+".pbf")
	seq := filepath.Join(dir, name+".geojsonseq")
	args := []string{"tags-filter", "-O", "-o", pbf}
	if nodesOnly {
		args = append(args, "--omit-referenced")
	}
	args = append(append(args, src), exprs...)
	if err := osmium(ctx, args...); err != nil {
		return nil, err
	}
	if err := osmium(ctx, "export", "-O", "-f", "geojsonseq", "-o", seq, "-a", "type,id",
		"--format-option", "print_record_separator=false", pbf); err != nil {
		return nil, err
	}
	fh, err := os.Open(seq)
	if err != nil {
		return nil, err
	}
	defer fh.Close()
	var out []feature
	sc := bufio.NewScanner(fh)
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	for sc.Scan() {
		var f feature
		if json.Unmarshal(sc.Bytes(), &f) == nil {
			out = append(out, f)
		}
	}
	return out, sc.Err()
}

// center of a GeoJSON geometry: the point itself, or the mean of a polygon's outer ring.
func center(f feature) (float64, float64, bool) {
	switch f.Geometry.Type {
	case "Point":
		var p [2]float64
		if json.Unmarshal(f.Geometry.Coordinates, &p) == nil {
			return p[1], p[0], true
		}
	case "Polygon":
		var rings [][][2]float64
		if json.Unmarshal(f.Geometry.Coordinates, &rings) == nil && len(rings) > 0 {
			return mean(rings[0])
		}
	case "MultiPolygon":
		var polys [][][][2]float64
		if json.Unmarshal(f.Geometry.Coordinates, &polys) == nil && len(polys) > 0 && len(polys[0]) > 0 {
			return mean(polys[0][0])
		}
	case "LineString":
		var line [][2]float64
		if json.Unmarshal(f.Geometry.Coordinates, &line) == nil && len(line) > 0 {
			return mean(line)
		}
	}
	return 0, 0, false
}

func mean(ring [][2]float64) (float64, float64, bool) {
	if len(ring) == 0 {
		return 0, 0, false
	}
	var la, lo float64
	for _, p := range ring {
		lo += p[0]
		la += p[1]
	}
	n := float64(len(ring))
	return la / n, lo / n, true
}

func tags(f feature) map[string]string {
	t := map[string]string{}
	for k, v := range f.Properties {
		if s, ok := v.(string); ok && !strings.HasPrefix(k, "@") {
			t[k] = s
		}
	}
	return t
}

func osmID(f feature) (string, int64) {
	typ, _ := f.Properties["@type"].(string)
	id, _ := f.Properties["@id"].(float64)
	return typ, int64(id)
}

// ------------------------------------------------------------------ states (point in polygon)

type statePoly struct {
	name                       string
	rings                      [][][2]float64 // outer rings of all parts
	minLa, maxLa, minLo, maxLo float64
}

var stateNames = map[string]string{
	"Tamil Nadu": "Tamil Nadu", "Kerala": "Kerala", "Karnataka": "Karnataka", "Andhra Pradesh": "Andhra Pradesh",
	"Telangana": "Telangana", "Puducherry": "Puducherry", "Lakshadweep": "Lakshadweep",
}

func loadStates(fs []feature) []statePoly {
	var out []statePoly
	for _, f := range fs {
		t := tags(f)
		if t["admin_level"] != "4" {
			continue
		}
		name := stateNames[first(t["name:en"], t["name"])]
		if name == "" {
			continue
		}
		sp := statePoly{name: name, minLa: 90, maxLa: -90, minLo: 180, maxLo: -180}
		var polys [][][][2]float64
		switch f.Geometry.Type {
		case "Polygon":
			var rings [][][2]float64
			if json.Unmarshal(f.Geometry.Coordinates, &rings) == nil {
				polys = [][][][2]float64{rings}
			}
		case "MultiPolygon":
			_ = json.Unmarshal(f.Geometry.Coordinates, &polys)
		}
		for _, p := range polys {
			if len(p) == 0 {
				continue
			}
			sp.rings = append(sp.rings, p[0])
			for _, c := range p[0] {
				sp.minLo, sp.maxLo = math.Min(sp.minLo, c[0]), math.Max(sp.maxLo, c[0])
				sp.minLa, sp.maxLa = math.Min(sp.minLa, c[1]), math.Max(sp.maxLa, c[1])
			}
		}
		if len(sp.rings) > 0 {
			out = append(out, sp)
		}
	}
	return out
}

func inRing(lat, lon float64, ring [][2]float64) bool {
	in := false
	for i, j := 0, len(ring)-1; i < len(ring); j, i = i, i+1 {
		xi, yi, xj, yj := ring[i][0], ring[i][1], ring[j][0], ring[j][1]
		if (yi > lat) != (yj > lat) && lon < (xj-xi)*(lat-yi)/(yj-yi)+xi {
			in = !in
		}
	}
	return in
}

func stateAt(states []statePoly, lat, lon float64) string {
	for _, s := range states {
		if lat < s.minLa || lat > s.maxLa || lon < s.minLo || lon > s.maxLo {
			continue
		}
		for _, r := range s.rings {
			if inRing(lat, lon, r) {
				return s.name
			}
		}
	}
	return ""
}

// ------------------------------------------------------------------ the extract run

type nearbyRow struct {
	StationID string `json:"station_id"`
	Category  string `json:"category"`
	Name      string `json:"name"`
	DistanceM int    `json:"distance_m"`
}

type desertRow struct {
	Lat     float64 `json:"lat"`
	Lon     float64 `json:"lon"`
	State   string  `json:"state"`
	KmToDC  float64 `json:"km_to_dc"`
	KmToAny float64 `json:"km_to_any"`
}

var amenityCategory = map[string]string{
	"amenity=restaurant": "food", "amenity=cafe": "food", "amenity=fast_food": "food", "amenity=food_court": "food",
	"amenity=toilets": "toilets", "amenity=atm": "atm", "amenity=bank": "atm", "amenity=fuel": "fuel",
	"amenity=pharmacy": "pharmacy", "amenity=hospital": "hospital", "amenity=clinic": "hospital",
	"shop=supermarket": "shop", "shop=convenience": "shop", "shop=bakery": "food",
	"tourism=hotel": "hotel", "tourism=motel": "hotel", "tourism=guest_house": "hotel",
}

func (c *client) fromExtract(ctx context.Context, url, dir string, now int64) ([]Station, []nearbyRow, []desertRow, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, nil, err
	}
	src := filepath.Join(dir, "south.osm.pbf")
	fresh, err := c.download(ctx, url, src)
	if err != nil {
		if _, statErr := os.Stat(src); statErr != nil {
			return nil, nil, nil, err
		}
		c.log.Warn("extract download failed, using the previous copy", "err", err)
	}
	c.log.Info("extract ready", "new_download", fresh)

	evf, err := filterExport(ctx, src, "ev", false,
		"nwr/amenity=charging_station", "nwr/fuel:electricity=yes", "nwr/charging_station=yes",
		"nwr/charging_station:battery_swapping=yes", "nwr/amenity=battery_swapping")
	if err != nil {
		return nil, nil, nil, err
	}
	var states []statePoly
	if c.boundaries {
		stf, err := filterExport(ctx, src, "states", false, "r/boundary=administrative")
		if err != nil {
			c.log.Warn("state boundaries unavailable, using nearest towns", "err", err)
		}
		states = loadStates(stf)
	}
	// Points of interest as nodes only (most shops, ATMs, toilets and eateries are mapped as
	// nodes; buildings mapped as areas are missed, which the UI states).
	amf, err := filterExport(ctx, src, "amenities", true,
		"n/amenity=restaurant,cafe,fast_food,food_court,toilets,atm,bank,fuel,pharmacy,hospital,clinic",
		"n/shop=supermarket,convenience,bakery", "n/tourism=hotel,motel,guest_house")
	if err != nil {
		c.log.Warn("amenities unavailable", "err", err)
	}
	plf, err := filterExport(ctx, src, "places", true, "n/place=city,town,village")
	if err != nil {
		c.log.Warn("places unavailable", "err", err)
	}

	var stations []Station
	for _, f := range uniqueByID(evf) {
		lat, lon, ok := center(f)
		if !ok {
			continue
		}
		typ, id := osmID(f)
		if typ == "" {
			continue
		}
		t := tags(f)
		st := stateAt(states, lat, lon)
		if len(states) == 0 {
			if s, d := nearestState(lat, lon); d < 250_000 {
				st = s
			} else {
				st = ""
			}
		}
		if st == "" {
			continue // outside South India (the extract has a margin)
		}
		stations = append(stations, osmStation(osmElement{Type: typ, ID: id, Lat: lat, Lon: lon, Tags: t}, st, now))
	}

	// Amenities within 300 m of each charger, via a coarse grid.
	type poi struct {
		lat, lon  float64
		cat, name string
	}
	grid := map[[2]int][]poi{}
	cell := func(la, lo float64) [2]int { return [2]int{int(math.Floor(la / 0.005)), int(math.Floor(lo / 0.005))} }
	for _, f := range amf {
		la, lo, ok := center(f)
		if !ok {
			continue
		}
		t := tags(f)
		var cat string
		for kv, cv := range amenityCategory {
			k, v, _ := strings.Cut(kv, "=")
			if t[k] == v {
				cat = cv
				break
			}
		}
		if cat == "" {
			continue
		}
		k := cell(la, lo)
		grid[k] = append(grid[k], poi{la, lo, cat, first(t["name:en"], t["name"], t["brand"])})
	}
	var nearby []nearbyRow
	for _, s := range stations {
		k := cell(s.Lat, s.Lon)
		var rows []nearbyRow
		for dy := -1; dy <= 1; dy++ {
			for dx := -1; dx <= 1; dx++ {
				for _, p := range grid[[2]int{k[0] + dy, k[1] + dx}] {
					if d := haversineM(s.Lat, s.Lon, p.lat, p.lon); d <= 300 {
						rows = append(rows, nearbyRow{StationID: s.ID, Category: p.cat, Name: p.name, DistanceM: int(d)})
					}
				}
			}
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].DistanceM < rows[j].DistanceM })
		if len(rows) > 30 {
			rows = rows[:30]
		}
		nearby = append(nearby, rows...)
	}

	return stations, nearby, desertGrid(plf, stations, states), nil
}

// desertGrid: for every 0.1° cell (~11 km) that has at least one city, town or village in it,
// the distance from the cell's centre to the nearest DC fast charger and to any charger. Cells
// where nobody lives (sea, forest) are left out, so a "desert" means people far from charging.
func desertGrid(places []feature, stations []Station, states []statePoly) []desertRow {
	cells := map[[2]int]bool{}
	for _, f := range places {
		la, lo, ok := center(f)
		if !ok {
			continue
		}
		cells[[2]int{int(math.Floor(la * 10)), int(math.Floor(lo * 10))}] = true
	}
	out := make([]desertRow, 0, len(cells))
	for k := range cells {
		la, lo := (float64(k[0])+0.5)/10, (float64(k[1])+0.5)/10
		st := ""
		if len(states) > 0 {
			st = stateAt(states, la, lo)
		} else if s, d := nearestState(la, lo); d < 250_000 {
			st = s
		}
		if st == "" {
			continue // outside South India (the extract has a margin)
		}
		dDC, dAny := 999.0, 999.0
		for _, s := range stations {
			d := haversineM(la, lo, s.Lat, s.Lon) / 1000
			dAny = math.Min(dAny, d)
			if s.DC == 1 {
				dDC = math.Min(dDC, d)
			}
		}
		out = append(out, desertRow{Lat: math.Round(la*100) / 100, Lon: math.Round(lo*100) / 100, State: st, KmToDC: dDC, KmToAny: dAny})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].KmToDC > out[j].KmToDC })
	return out
}

// uniqueByID keeps one feature per OSM object. osmium export writes a closed way twice, as a
// LineString and as a (Multi)Polygon, when its tags do not settle whether it is an area
// (amenity=charging_station does not). The two have slightly different centres (the LineString
// counts the closing point twice), so keeping both made the station flip between versions on
// every refresh (docs/INCIDENTS.md #16). The polygon wins; the choice is deterministic.
func uniqueByID(fs []feature) []feature {
	idx := map[string]int{}
	var out []feature
	for _, f := range fs {
		typ, id := osmID(f)
		key := typ + "/" + strconv.FormatInt(id, 10)
		if i, seen := idx[key]; seen {
			if strings.HasSuffix(f.Geometry.Type, "Polygon") && !strings.HasSuffix(out[i].Geometry.Type, "Polygon") {
				out[i] = f
			}
			continue
		}
		idx[key] = len(out)
		out = append(out, f)
	}
	return out
}
