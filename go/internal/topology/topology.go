// Package topology generates a synthetic but geographically plausible
// distribution network for Tamil Nadu: substations around real cities,
// feeders, distribution transformers (DTs) and the devices behind them.
//
// Everything is derived from a seed, so the same seed always gives the same
// network, and the Flink jobs, ClickHouse and the simulator agree on it.
package topology

import (
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
)

// City is a real Tamil Nadu city with an approximate centre and a weight
// (roughly proportional to electricity demand) used to place substations.
type City struct {
	Code   string
	Name   string
	Lat    float64
	Lon    float64
	Weight float64
}

// Cities used to place substations. Coordinates are approximate city centres.
var Cities = []City{
	{"CHN", "Chennai", 13.0827, 80.2707, 10},
	{"CBE", "Coimbatore", 11.0168, 76.9558, 5},
	{"MDU", "Madurai", 9.9252, 78.1198, 3.5},
	{"TRY", "Tiruchirappalli", 10.7905, 78.7047, 3},
	{"SLM", "Salem", 11.6643, 78.1460, 2.5},
	{"TUP", "Tiruppur", 11.1085, 77.3411, 3},
	{"ERD", "Erode", 11.3410, 77.7172, 2},
	{"TEN", "Tirunelveli", 8.7139, 77.7567, 2},
	{"VLR", "Vellore", 12.9165, 79.1325, 2},
	{"TUT", "Thoothukudi", 8.7642, 78.1348, 1.8},
	{"TNJ", "Thanjavur", 10.7870, 79.1378, 1.5},
	{"DGL", "Dindigul", 10.3673, 77.9803, 1.2},
	{"KPM", "Kanchipuram", 12.8342, 79.7036, 1.5},
	{"HSR", "Hosur", 12.7409, 77.8253, 2},
	{"NGL", "Nagercoil", 8.1833, 77.4119, 1.2},
	{"KRR", "Karur", 10.9601, 78.0766, 1},
	{"CUD", "Cuddalore", 11.7480, 79.7714, 1},
	{"KMB", "Kumbakonam", 10.9617, 79.3881, 0.8},
	{"SVK", "Sivakasi", 9.4533, 77.8024, 0.8},
	{"VPM", "Villupuram", 11.9401, 79.4861, 0.8},
	{"OTY", "Ooty", 11.4102, 76.6950, 0.5},
	{"KGI", "Krishnagiri", 12.5186, 78.2137, 0.7},
}

type Substation struct {
	ID        string  `json:"substation_id"`
	Name      string  `json:"name"`
	City      string  `json:"city"`
	Lat       float64 `json:"lat"`
	Lon       float64 `json:"lon"`
	NominalKV float64 `json:"nominal_kv"`
}

type Feeder struct {
	ID           string `json:"feeder_id"`
	SubstationID string `json:"substation_id"`
}

type Transformer struct {
	ID           string  `json:"transformer_id"`
	FeederID     string  `json:"feeder_id"`
	SubstationID string  `json:"substation_id"`
	Lat          float64 `json:"lat"`
	Lon          float64 `json:"lon"`
	KVA          float64 `json:"kva"`
}

type Kind string

const (
	KindMeter    Kind = "METER"
	KindInverter Kind = "INVERTER"
	KindCharger  Kind = "CHARGER"
	KindPMU      Kind = "PMU"
)

// Device is one telemetry source. Fields that do not apply to a kind are zero.
type Device struct {
	ID            string  `json:"device_id"`
	Kind          Kind    `json:"kind"`
	SubstationID  string  `json:"substation_id"`
	FeederID      string  `json:"feeder_id,omitempty"`
	TransformerID string  `json:"transformer_id,omitempty"`
	Lat           float64 `json:"lat"`
	Lon           float64 `json:"lon"`
	Class         string  `json:"class,omitempty"`       // meter: home, shop, factory
	NetMetered    bool    `json:"net_metered"`           // meter: registered for net metering
	InverterID    string  `json:"inverter_id,omitempty"` // meter: its rooftop inverter, if any
	MeterID       string  `json:"meter_id,omitempty"`    // inverter: the meter it sits behind
	RatedKW       float64 `json:"rated_kw,omitempty"`    // inverter
	SiteType      string  `json:"site_type,omitempty"`   // charger: highway, mall, depot, residential
	MaxPowerKW    float64 `json:"max_power_kw,omitempty"`
}

type Network struct {
	Seed         uint64        `json:"seed"`
	Substations  []Substation  `json:"substations"`
	Feeders      []Feeder      `json:"feeders"`
	Transformers []Transformer `json:"transformers"`
	Devices      []Device      `json:"devices"`
}

// Generate builds a network with roughly `devices` meters, inverters and
// chargers (PMUs, one per substation, come on top).
func Generate(devices int, seed uint64) *Network {
	if devices < 200 {
		devices = 200
	}
	r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	n := &Network{Seed: seed}

	nMeters := int(float64(devices) * 0.88)
	nInverters := int(float64(devices) * 0.09)
	nChargers := devices - nMeters - nInverters
	nSubs := clamp(devices/200, 12, 600)

	// Substations: allocate to cities by weight (largest remainder), at least one each
	// while there are enough substations to go round.
	alloc := allocate(nSubs, Cities)
	for ci, c := range Cities {
		for k := 0; k < alloc[ci]; k++ {
			// Spread substations around the city centre: ~3-12 km for big cities.
			spread := 0.03 + 0.012*math.Sqrt(c.Weight)
			lat, lon := jitter(r, c.Lat, c.Lon, spread)
			kv := 33.0
			if k == 0 && c.Weight >= 2 {
				kv = 110
			}
			n.Substations = append(n.Substations, Substation{
				ID:        fmt.Sprintf("SS-%s-%02d", c.Code, k+1),
				Name:      fmt.Sprintf("%s %s", c.Name, substationSuffix(k)),
				City:      c.Name,
				Lat:       round(lat, 5),
				Lon:       round(lon, 5),
				NominalKV: kv,
			})
		}
	}

	// Feeders and transformers. Aim for ~30 meters per transformer.
	nDTs := clamp(nMeters/30, len(n.Substations)*2, 1<<30)
	dtPerSub := spreadInt(nDTs, len(n.Substations))
	for si, s := range n.Substations {
		nFeeders := 3 + r.IntN(4)
		for f := 0; f < nFeeders; f++ {
			n.Feeders = append(n.Feeders, Feeder{ID: fmt.Sprintf("FD-%s-%02d", s.ID[3:], f+1), SubstationID: s.ID})
		}
		feeders := n.Feeders[len(n.Feeders)-nFeeders:]
		for d := 0; d < dtPerSub[si]; d++ {
			fd := feeders[d%nFeeders]
			lat, lon := jitter(r, s.Lat, s.Lon, 0.025)
			kva := 0.0 // sized below, once the load behind it is known
			n.Transformers = append(n.Transformers, Transformer{
				ID:           fmt.Sprintf("DT-%s-%03d", s.ID[3:], d+1),
				FeederID:     fd.ID,
				SubstationID: s.ID,
				Lat:          round(lat, 5),
				Lon:          round(lon, 5),
				KVA:          kva,
			})
		}
	}

	// Meters spread evenly over transformers.
	perDT := spreadInt(nMeters, len(n.Transformers))
	mi := 0
	for ti, t := range n.Transformers {
		for k := 0; k < perDT[ti]; k++ {
			mi++
			class := "home"
			switch x := r.Float64(); {
			case x < 0.06:
				class = "factory"
			case x < 0.22:
				class = "shop"
			}
			lat, lon := jitter(r, t.Lat, t.Lon, 0.004)
			n.Devices = append(n.Devices, Device{
				ID: fmt.Sprintf("MT-%07d", mi), Kind: KindMeter,
				SubstationID: t.SubstationID, FeederID: t.FeederID, TransformerID: t.ID,
				Lat: round(lat, 5), Lon: round(lon, 5), Class: class,
			})
		}
	}

	// Inverters: attach to a random subset of meters, which become net-metered.
	meterIdx := r.Perm(nMeters)
	for k := 0; k < nInverters && k < nMeters; k++ {
		m := &n.Devices[meterIdx[k]]
		id := fmt.Sprintf("INV-%06d", k+1)
		rated := []float64{2, 3, 3, 5, 5, 7.5, 10}[r.IntN(7)]
		if m.Class == "factory" {
			rated *= 8
		}
		m.NetMetered = true
		m.InverterID = id
		n.Devices = append(n.Devices, Device{
			ID: id, Kind: KindInverter, SubstationID: m.SubstationID, FeederID: m.FeederID,
			TransformerID: m.TransformerID, Lat: m.Lat, Lon: m.Lon, MeterID: m.ID, RatedKW: rated,
		})
	}

	// Chargers: placed at transformers, weighted towards big cities.
	sites := []struct {
		name string
		kw   []float64
		p    float64
	}{
		{"highway", []float64{60, 60, 120}, 0.25},
		{"mall", []float64{30, 60}, 0.25},
		{"depot", []float64{60, 120, 240}, 0.15},
		{"residential", []float64{7.4, 7.4, 11}, 0.35},
	}
	var depotDT Transformer
	depotLeft := 0
	for k := 0; k < nChargers; k++ {
		t := n.Transformers[r.IntN(len(n.Transformers))]
		x, si := r.Float64(), 0
		for acc := 0.0; si < len(sites)-1; si++ {
			acc += sites[si].p
			if x < acc {
				break
			}
		}
		site := sites[si]
		if site.name == "depot" {
			// Bus and fleet depots put several fast chargers on one transformer: the classic
			// place where EVs overload a distribution transformer.
			if depotLeft == 0 {
				depotDT, depotLeft = t, 4
			}
			t = depotDT
			depotLeft--
		}
		lat, lon := jitter(r, t.Lat, t.Lon, 0.006)
		n.Devices = append(n.Devices, Device{
			ID: fmt.Sprintf("EVC-%05d", k+1), Kind: KindCharger, SubstationID: t.SubstationID,
			FeederID: t.FeederID, TransformerID: t.ID, Lat: round(lat, 5), Lon: round(lon, 5),
			SiteType: site.name, MaxPowerKW: site.kw[r.IntN(len(site.kw))],
		})
	}

	// Size each transformer for the diversified peak behind it, then round up to a standard
	// rating, so a normal evening peaks around half to three quarters of the rating and an
	// overload means something. Chargers count at 35% of their power: planners assume not
	// every charger runs at once, which is exactly why a depot charging its whole fleet
	// overloads the transformer (and why smart charging exists).
	peak := map[string]float64{}
	for _, d := range n.Devices {
		switch d.Kind {
		case KindMeter:
			peak[d.TransformerID] += map[string]float64{"home": 2.2, "shop": 2.6, "factory": 17}[d.Class] * 0.6
		case KindCharger:
			peak[d.TransformerID] += d.MaxPowerKW * 0.35
		}
	}
	ratings := []float64{25, 63, 100, 160, 250, 400, 630}
	for i := range n.Transformers {
		need := peak[n.Transformers[i].ID] * 1.45 / 0.9 // kW -> kVA at 0.9 power factor, with margin
		kva := ratings[len(ratings)-1]
		for _, rt := range ratings {
			if rt >= need {
				kva = rt
				break
			}
		}
		n.Transformers[i].KVA = kva
	}

	// One PMU per substation.
	for _, s := range n.Substations {
		n.Devices = append(n.Devices, Device{
			ID: "PMU-" + s.ID[3:], Kind: KindPMU, SubstationID: s.ID, Lat: s.Lat, Lon: s.Lon,
		})
	}
	return n
}

// ByKind returns the devices of one kind, in generation order.
func (n *Network) ByKind(k Kind) []Device {
	var out []Device
	for _, d := range n.Devices {
		if d.Kind == k {
			out = append(out, d)
		}
	}
	return out
}

func allocate(total int, cities []City) []int {
	var sum float64
	for _, c := range cities {
		sum += c.Weight
	}
	out := make([]int, len(cities))
	type rem struct {
		i int
		r float64
	}
	var rems []rem
	used := 0
	for i, c := range cities {
		exact := float64(total) * c.Weight / sum
		out[i] = int(exact)
		used += out[i]
		rems = append(rems, rem{i, exact - float64(out[i])})
	}
	sort.Slice(rems, func(a, b int) bool { return rems[a].r > rems[b].r })
	for k := 0; used < total; k++ {
		out[rems[k%len(rems)].i]++
		used++
	}
	return out
}

func spreadInt(total, buckets int) []int {
	out := make([]int, buckets)
	for i := range out {
		out[i] = total / buckets
		if i < total%buckets {
			out[i]++
		}
	}
	return out
}

func jitter(r *rand.Rand, lat, lon, spread float64) (float64, float64) {
	a := r.Float64() * 2 * math.Pi
	d := spread * math.Sqrt(r.Float64())
	return lat + d*math.Sin(a), lon + d*math.Cos(a)/math.Cos(lat*math.Pi/180)
}

func substationSuffix(k int) string {
	names := []string{"Central", "North", "South", "East", "West", "Industrial Estate", "Bypass", "Junction", "Nagar", "Puram", "Road", "Colony"}
	if k < len(names) {
		return names[k]
	}
	return fmt.Sprintf("Zone %d", k+1)
}

func clamp(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func round(v float64, places int) float64 {
	p := math.Pow(10, float64(places))
	return math.Round(v*p) / p
}
