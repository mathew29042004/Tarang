package topology

import (
	"reflect"
	"testing"
)

func TestDeterministicAndConsistent(t *testing.T) {
	a, b := Generate(5000, 42), Generate(5000, 42)
	if !reflect.DeepEqual(a, b) {
		t.Fatal("same seed must give the same network")
	}
	if len(a.Substations) < 12 {
		t.Fatalf("too few substations: %d", len(a.Substations))
	}
	subs := map[string]bool{}
	for _, s := range a.Substations {
		subs[s.ID] = true
		if s.Lat < 8 || s.Lat > 13.6 || s.Lon < 76.2 || s.Lon > 80.5 {
			t.Errorf("%s outside Tamil Nadu: %v,%v", s.ID, s.Lat, s.Lon)
		}
	}
	dts := map[string]Transformer{}
	for _, d := range a.Transformers {
		dts[d.ID] = d
	}
	ids := map[string]bool{}
	inverters := map[string]string{}
	for _, d := range a.Devices {
		if ids[d.ID] {
			t.Fatalf("duplicate id %s", d.ID)
		}
		ids[d.ID] = true
		if !subs[d.SubstationID] {
			t.Fatalf("%s: unknown substation %s", d.ID, d.SubstationID)
		}
		if d.Kind == KindMeter || d.Kind == KindInverter || d.Kind == KindCharger {
			if dts[d.TransformerID].SubstationID != d.SubstationID {
				t.Fatalf("%s: transformer %s is not in %s", d.ID, d.TransformerID, d.SubstationID)
			}
		}
		if d.Kind == KindInverter {
			inverters[d.ID] = d.MeterID
		}
	}
	for _, d := range a.Devices {
		if d.Kind == KindMeter && d.NetMetered && inverters[d.InverterID] != d.ID {
			t.Fatalf("%s: net-metered without a matching inverter", d.ID)
		}
	}
}
