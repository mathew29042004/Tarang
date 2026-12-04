package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestOSMTagsBecomeAStation(t *testing.T) {
	e := osmElement{Type: "node", ID: 42, Lat: 13.05, Lon: 80.25, Tags: map[string]string{
		"amenity": "charging_station", "name": "Example Mall Charging", "operator": "Tata Power",
		"socket:type2_combo": "2", "socket:type2_combo:output": "60 kW", "socket:type2": "1",
		"capacity": "3", "fee": "yes", "charge": "₹18/kWh", "opening_hours": "24/7", "payment:upi": "yes",
		"motorcar": "yes", "addr:street": "Anna Salai", "addr:city": "Chennai",
	}}
	s := osmStation(e, "Tamil Nadu", 1)
	if s.ID != "osm:node/42" || s.State != "Tamil Nadu" || s.Operator != "Tata Power" {
		t.Fatalf("identity: %+v", s)
	}
	if s.MaxPowerKW != 60 || s.DC != 1 || s.Points != 3 {
		t.Fatalf("specs: max %v dc %v points %v", s.MaxPowerKW, s.DC, s.Points)
	}
	if !strings.Contains(s.ConnJSON, `"CCS2"`) || !strings.Contains(s.ConnJSON, `"Type 2"`) {
		t.Fatalf("connectors: %s", s.ConnJSON)
	}
	if s.Fee != "yes: ₹18/kWh" || s.Payment != "upi" || s.Address != "Anna Salai, Chennai" || s.Vehicles != "motorcar" {
		t.Fatalf("details: %+v", s)
	}
}

func TestDesertGridKeepsOnlyPopulatedCellsAndMeasuresDistance(t *testing.T) {
	village := func(lat, lon float64) feature {
		var f feature
		_ = json.Unmarshal([]byte(fmt.Sprintf(`{"type":"Feature","geometry":{"type":"Point","coordinates":[%f,%f]},"properties":{"@type":"node","@id":1,"place":"village"}}`, lon, lat)), &f)
		return f
	}
	// Two villages in the same cell near Chennai, one near Madurai; a DC charger in Chennai.
	places := []feature{village(13.081, 80.271), village(13.089, 80.279), village(9.925, 78.119)}
	stations := []Station{{ID: "osm:node/1", Lat: 13.08, Lon: 80.27, DC: 1}}
	rows := desertGrid(places, stations, nil)
	if len(rows) != 2 {
		t.Fatalf("want 2 populated cells, got %d", len(rows))
	}
	if rows[0].State != "Tamil Nadu" || rows[0].KmToDC < 350 || rows[0].KmToDC > 450 {
		t.Fatalf("Madurai cell first (furthest), ~400 km from Chennai: %+v", rows[0])
	}
	if rows[1].KmToDC > 10 {
		t.Fatalf("Chennai cell next to the charger: %+v", rows[1])
	}
}

func TestUniqueByIDPrefersThePolygonCopyOfAClosedWay(t *testing.T) {
	parse := func(js string) feature {
		var f feature
		if err := json.Unmarshal([]byte(js), &f); err != nil {
			t.Fatal(err)
		}
		return f
	}
	line := parse(`{"type":"Feature","geometry":{"type":"LineString","coordinates":[[0,0],[1,0],[1,1],[0,0]]},"properties":{"@type":"way","@id":7}}`)
	poly := parse(`{"type":"Feature","geometry":{"type":"MultiPolygon","coordinates":[[[[0,0],[1,0],[1,1],[0,0]]]]},"properties":{"@type":"way","@id":7}}`)
	node := parse(`{"type":"Feature","geometry":{"type":"Point","coordinates":[5,5]},"properties":{"@type":"node","@id":7}}`)
	for _, order := range [][]feature{{line, poly, node}, {poly, line, node}} {
		got := uniqueByID(order)
		if len(got) != 2 || got[0].Geometry.Type != "MultiPolygon" || got[1].Geometry.Type != "Point" {
			t.Fatalf("want polygon way + node, got %d: %s, %s", len(got), got[0].Geometry.Type, got[len(got)-1].Geometry.Type)
		}
	}
}

func TestConnectorOrderIsDeterministic(t *testing.T) {
	tags := map[string]string{"amenity": "charging_station", "socket:type2_combo": "1", "socket:type2_combo:output": "60 kW",
		"socket:chademo": "1", "socket:chademo:output": "50 kW", "socket:type2": "2", "socket:type2:output": "22 kW"}
	first := osmStation(osmElement{Type: "node", ID: 1, Tags: tags}, "Tamil Nadu", 1).ConnJSON
	for i := 0; i < 200; i++ { // map iteration order changes between calls
		if got := osmStation(osmElement{Type: "node", ID: 1, Tags: tags}, "Tamil Nadu", 1).ConnJSON; got != first {
			t.Fatalf("connector JSON changed between runs:\n%s\n%s", first, got)
		}
	}
}
