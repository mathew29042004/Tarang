package main

import (
	"strings"
	"testing"
)

// A trimmed Open Charge Map response (verbose=false, compact=false), shaped like the real API.
const ocmFixture = `[
 {"ID": 201, "UsageCost": "₹21/kWh", "NumberOfPoints": 2, "DateLastVerified": "2026-10-02T09:15:00Z",
  "StatusType": {"Title": "Operational"},
  "OperatorInfo": {"Title": "Tata Power", "WebsiteURL": "https://tatapower.com", "PhonePrimaryContact": "1800 209 5161"},
  "AddressInfo": {"Title": "Phoenix Mall", "AddressLine1": "Velachery Main Rd", "Town": "Chennai", "StateOrProvince": "TN",
    "Postcode": "600042", "Latitude": 12.9915, "Longitude": 80.2167},
  "Connections": [
    {"ConnectionType": {"Title": "CCS (Type 2)"}, "CurrentType": {"Title": "DC"}, "PowerKW": 60, "Quantity": 1},
    {"ConnectionType": {"Title": "Type 2 (Socket Only)"}, "CurrentType": {"Title": "AC (Three-Phase)"}, "PowerKW": 7.4, "Quantity": null}
  ]},
 {"ID": 202, "OperatorInfo": {"Title": "(Unknown Operator)"},
  "AddressInfo": {"Title": "Highway stop", "StateOrProvince": "", "Latitude": 15.49, "Longitude": 73.83},
  "Connections": []}
]`

func TestOCMResponseBecomesStations(t *testing.T) {
	out, err := parseOCM([]byte(ocmFixture), 1)
	if err != nil || len(out) != 2 {
		t.Fatalf("parse: %v %d", err, len(out))
	}
	s := out[0]
	if s.ID != "ocm:201" || s.Operator != "Tata Power" || s.MaxPowerKW != 60 || s.DC != 1 || s.Points != 2 {
		t.Fatalf("station: %+v", s)
	}
	if s.LastVerified != "2026-10-02" || s.Status != "Operational" || s.Address != "Velachery Main Rd, Chennai, 600042" {
		t.Fatalf("details: %+v", s)
	}
	if !strings.HasPrefix(s.ConnJSON, `[{"type":"CCS (Type 2)","power_kw":60,"count":1}`) || !strings.Contains(s.ConnJSON, `"count":1}]`) {
		t.Fatalf("connectors (null quantity counts as 1): %s", s.ConnJSON)
	}
	if out[1].Operator != "" {
		t.Fatalf("'(Unknown Operator)' must not become an operator: %q", out[1].Operator)
	}
}

func TestInRegionDropsStationsOutsideSouthIndiaAndFixesState(t *testing.T) {
	out, _ := parseOCM([]byte(ocmFixture), 1)
	in, outside := inRegion(out)
	if outside != 1 || len(in) != 1 {
		t.Fatalf("Panaji (Goa) should be dropped: in %d outside %d", len(in), outside)
	}
	if in[0].State != "Tamil Nadu" {
		t.Fatalf("free-text 'TN' should become Tamil Nadu: %q", in[0].State)
	}
}

func osmAt(id string, lat, lon float64, name string) Station {
	return finish(Station{ID: id, Source: "OpenStreetMap", Name: name, Lat: lat, Lon: lon, State: "Tamil Nadu"})
}

func ocmAt(id string, lat, lon float64, name, op string, kw float64) Station {
	return finish(Station{ID: id, Source: "Open Charge Map", Name: name, Operator: op, Lat: lat, Lon: lon, State: "Tamil Nadu",
		Connectors: []Connector{{Type: "CCS (Type 2)", PowerKW: kw, Count: 1}}, Phone: "123"})
}

func TestConflationKeepsTheOSMIdAndFillsMissingDetails(t *testing.T) {
	osm := []Station{osmAt("osm:node/1", 13.0, 80.0, "Mall charging")}
	osm[0].Phone = "osm-phone"
	ocm := []Station{ocmAt("ocm:9", 13.0003, 80.0, "Mall", "Statiq", 60)} // ~33 m
	out, st := conflate(osm, ocm)
	if len(out) != 1 || st.Matched != 1 || st.OCMOnly != 0 {
		t.Fatalf("want one merged station: %+v %+v", out, st)
	}
	m := out[0]
	if m.ID != "osm:node/1" || m.Lat != 13.0 || m.Name != "Mall charging" || m.MatchedID != "ocm:9" {
		t.Fatalf("identity and location must stay OSM's: %+v", m)
	}
	if m.MaxPowerKW != 60 || m.DC != 1 || m.Operator != "Statiq" || m.Source != "OpenStreetMap + Open Charge Map" {
		t.Fatalf("missing details should come from OCM: %+v", m)
	}
	if m.Phone != "osm-phone" {
		t.Fatalf("OSM's own values win: %q", m.Phone)
	}
	if st.EnrichedPower != 1 || st.EnrichedConnectors != 1 || st.EnrichedOperator != 1 {
		t.Fatalf("stats: %+v", st)
	}
}

func TestConflationIsOneToOneClosestFirstAndDropsOCMDuplicates(t *testing.T) {
	osm := []Station{osmAt("osm:node/1", 13.0, 80.0, "A"), osmAt("osm:node/2", 13.0, 80.0005, "B")} // ~54 m apart
	ocm := []Station{
		ocmAt("ocm:1", 13.0, 80.0004, "x", "", 30),  // 11 m from B, 43 m from A
		ocmAt("ocm:2", 13.0, 80.0001, "y", "", 50),  // 11 m from A
		ocmAt("ocm:3", 13.0, 80.00005, "z", "", 50), // 5 m from A: closest, wins A; ocm:2 then a duplicate of A
		ocmAt("ocm:4", 13.02, 80.0, "far", "", 7),   // 2.2 km: new site
	}
	out, st := conflate(osm, ocm)
	if st.Matched != 2 || st.OCMDuplicates != 1 || st.OCMOnly != 1 || len(out) != 3 {
		t.Fatalf("stats %+v, %d stations", st, len(out))
	}
	if out[0].MatchedID != "ocm:3" || out[1].MatchedID != "ocm:1" || out[2].ID != "ocm:4" {
		t.Fatalf("matches: %s %s %s", out[0].MatchedID, out[1].MatchedID, out[2].ID)
	}
}

func TestConflationUsesNamesBetween60And150m(t *testing.T) {
	osm := []Station{osmAt("osm:node/1", 13.0, 80.0, "Tata Power EZ Charge - Marina")}
	same := ocmAt("ocm:1", 13.001, 80.0, "Marina beach", "", 30)         // ~111 m, shares "marina"
	other := ocmAt("ocm:2", 12.999, 80.0, "EV Charging Station", "", 30) // ~111 m, only generic words
	out, st := conflate(osm, []Station{same, other})
	if st.Matched != 1 || out[0].MatchedID != "ocm:1" || st.OCMOnly != 1 {
		t.Fatalf("name match within 150 m only: %+v", st)
	}
}

func TestIslandTerritoriesGetTheirOwnState(t *testing.T) {
	if st, d := nearestState(12.04, 92.98); st != "Andaman and Nicobar Islands" || d > 100_000 {
		t.Fatalf("a Havelock Island charger was labelled %q (%.0f km away)", st, d/1000)
	}
	if st, _ := nearestState(10.57, 72.64); st != "Lakshadweep" {
		t.Fatalf("Agatti: %q", st)
	}
}
