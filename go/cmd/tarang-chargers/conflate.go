package main

import (
	"math"
	"sort"
	"strings"
	"unicode"
)

// Conflation of OpenStreetMap and Open Charge Map.
//
// The two sources overlap heavily and are complementary: OSM has the better locations and ids
// (check-ins are attached to OSM ids), OCM more often records connectors, power and the operator.
// Dropping OCM duplicates (the first version) threw that detail away, which is why "DC fast" was
// unknown for 94% of stations. Instead, a matched pair becomes one station: the OSM record, with
// every field it lacks filled from OCM, and the OCM id kept for provenance.
//
// Matching, one-to-one, closest first:
//   - within 60 m: the same site (both sources place pins on the forecourt), or
//   - within 150 m when the names or operators share a distinctive word ("Tata Power",
//     "Statiq", a mall's name), which catches pins placed at a site's entrance vs its chargers.
// A second OCM record within 60 m of an already matched OSM station is an OCM duplicate (common:
// one per operator app) and is dropped.

const (
	matchM     = 60.0
	nameMatchM = 150.0
)

// ConflationStats is recorded with each run.
type ConflationStats struct {
	OSM, OCM, Matched, OCMDuplicates, OCMOnly, OutsideRegion int
	EnrichedPower, EnrichedConnectors, EnrichedOperator      int
}

var genericWords = map[string]bool{
	"ev": true, "charging": true, "charger": true, "chargers": true, "station": true, "stations": true, "point": true,
	"points": true, "electric": true, "vehicle": true, "car": true, "the": true, "and": true, "of": true, "at": true,
	"hub": true, "plaza": true, "public": true, "fast": true, "dc": true, "ac": true, "pvt": true, "ltd": true,
	"limited": true, "private": true, "india": true, "road": true, "rd": true,
}

func words(s string) map[string]bool {
	out := map[string]bool{}
	for _, w := range strings.FieldsFunc(strings.ToLower(s), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }) {
		if len(w) > 2 && !genericWords[w] {
			out[w] = true
		}
	}
	return out
}

func shareWord(a, b Station) bool {
	wa := words(a.Name + " " + a.Operator)
	for w := range words(b.Name + " " + b.Operator) {
		if wa[w] {
			return true
		}
	}
	return false
}

// conflate merges OCM into OSM. Both inputs must already be inside the region.
func conflate(osm, ocm []Station) ([]Station, ConflationStats) {
	st := ConflationStats{OSM: len(osm), OCM: len(ocm)}
	type pair struct {
		i, j int
		d    float64
	}
	var cands []pair
	for j, c := range ocm {
		for i, o := range osm {
			if math.Abs(o.Lat-c.Lat) > 0.002 || math.Abs(o.Lon-c.Lon) > 0.002 { // ~200 m box first
				continue
			}
			d := haversineM(o.Lat, o.Lon, c.Lat, c.Lon)
			if d <= matchM || (d <= nameMatchM && shareWord(o, c)) {
				cands = append(cands, pair{i, j, d})
			}
		}
	}
	sort.Slice(cands, func(a, b int) bool {
		if cands[a].d != cands[b].d {
			return cands[a].d < cands[b].d
		}
		return cands[a].j < cands[b].j
	})
	out := make([]Station, len(osm))
	copy(out, osm)
	osmTaken := make([]bool, len(osm))
	ocmUsed := make([]bool, len(ocm))
	for _, p := range cands {
		if ocmUsed[p.j] {
			continue
		}
		if osmTaken[p.i] {
			if p.d <= matchM { // another OCM pin for a site already matched
				ocmUsed[p.j] = true
				st.OCMDuplicates++
			}
			continue
		}
		osmTaken[p.i], ocmUsed[p.j] = true, true
		st.Matched++
		out[p.i] = merge(out[p.i], ocm[p.j], &st)
	}
	for j, c := range ocm {
		if !ocmUsed[j] {
			out = append(out, c)
			st.OCMOnly++
		}
	}
	return out, st
}

// merge fills what the OSM station lacks from its OCM match.
func merge(o, c Station, st *ConflationStats) Station {
	if len(o.Connectors) == 0 && len(c.Connectors) > 0 {
		o.Connectors = append([]Connector(nil), c.Connectors...)
		st.EnrichedConnectors++
	}
	if o.MaxPowerKW == 0 && c.MaxPowerKW > 0 {
		st.EnrichedPower++
	}
	if o.DC == 0 && c.DC == 1 {
		o.DC = 1
	}
	if o.Operator == "" && c.Operator != "" {
		o.Operator = c.Operator
		st.EnrichedOperator++
	}
	o.Phone = first(o.Phone, c.Phone)
	o.Website = first(o.Website, c.Website)
	o.Fee = first(o.Fee, c.Fee)
	o.Address = first(o.Address, c.Address)
	o.Status = first(o.Status, c.Status)
	if o.Points == 0 {
		o.Points = c.Points
	}
	if c.LastVerified > o.LastVerified {
		o.LastVerified = c.LastVerified
	}
	o.Source = "OpenStreetMap + Open Charge Map"
	o.MatchedID = c.ID
	o.MaxPowerKW = 0 // recomputed from the merged connectors
	return finish(o)
}
