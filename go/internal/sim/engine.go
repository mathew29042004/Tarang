// Package sim runs the device fleet: smart meters behind data concentrators
// (DCUs), rooftop inverters, EV chargers behind a charge-point backend and
// substation PMUs behind a phasor data concentrator. It also injects faults
// and reports each one as a ground-truth label.
package sim

import (
	"context"
	"fmt"
	"hash/fnv"
	"log/slog"
	"math"
	"math/rand/v2"
	"sync/atomic"
	"time"

	pb "github.com/mathew29042004/tarang/go/gen/telemetryv1"
	"github.com/mathew29042004/tarang/go/internal/topology"
)

// Publisher sends one gateway batch. topic is the MQTT topic of the gateway.
// PublishBatch must finish reading b before it returns: the engine reuses the
// buffer behind b.Items straight afterwards.
type Publisher interface {
	PublishBatch(topic string, b *pb.TelemetryBatch) error
}

// Label is the ground truth for one injected fault.
type Label struct {
	LabelID      string `json:"label_id"`
	Fault        string `json:"fault"`
	EntityType   string `json:"entity_type"`
	EntityID     string `json:"entity_id"`
	SubstationID string `json:"substation_id"`
	StartMs      int64  `json:"start_ms"`
	EndMs        int64  `json:"end_ms"`
	Note         string `json:"note,omitempty"`
}

type LabelSink interface{ Label(Label) }

type Config struct {
	Net              *topology.Network
	MeterInterval    time.Duration
	InverterInterval time.Duration
	PMUHz            int
	FlushInterval    time.Duration
	TODOffset        time.Duration // shifts the time of day used by profiles, not timestamps
	FaultEvery       time.Duration // mean time between injected faults; 0 disables
	TamperWindow     time.Duration // must match the Flink tamper window
	Seed             uint64
	MaxChunk         int // readings per published batch
}

type Stats struct {
	Readings  atomic.Int64
	Batches   atomic.Int64
	Buffered  atomic.Int64
	Faults    atomic.Int64
	PubErrors atomic.Int64
}

type meterState struct {
	dev          *topology.Device
	inv          *invState
	scale        float64
	next         time.Time
	seq          uint64
	imp, exp     float64
	lastT        time.Time
	coverUntil   time.Time
	reverseUntil time.Time
	bypassUntil  time.Time
	dt           *dtState
	lastP        float64 // last net power, kept in dt.netKW
}

// dtState is the electrical state of one distribution transformer: what flows through it
// decides its loading, and loading decides the voltage its customers see.
type dtState struct {
	id            string
	kva           float64
	netKW         float64 // meters: import minus export
	evKW          float64 // chargers behind it
	chargers      []*chargerState
	overloadUntil time.Time // heat wave + EV surge
	heatFactor    float64   // household load multiplier while overloaded
	tapUntil      time.Time // stuck tap changer: voltage too high
	limitKW       float64   // smart-charging cap per charger (0 = none)
	limitUntil    time.Time
}

// loading is the transformer's load as a fraction of its rating (0.9 power factor).
// Negative means power flows back to the grid (rooftop solar exceeding local demand).
func (d *dtState) loading() float64 {
	if d == nil || d.kva == 0 {
		return 0
	}
	return (d.netKW + d.evKW) / (d.kva * 0.9)
}

type invState struct {
	dev           *topology.Device
	city          string
	next          time.Time
	seq           uint64
	energy        float64
	lastT         time.Time
	degradedUntil time.Time // soiling, a failed string, a derated inverter
}

type chargerState struct {
	dev           *topology.Device
	seq           uint64
	state         pb.ChargerState
	since         time.Time
	energy        float64
	need          float64
	accept        float64
	power         float64
	nextReport    time.Time
	lastT         time.Time
	errorCode     string
	faultUntil    time.Time
	stuckUntil    time.Time
	handshakeLeft int
	phaseEnd      time.Time
	dt            *dtState
}

type pmuState struct {
	dev *topology.Device
	sub *subState
	seq uint64
	kv  float64
}

type subState struct {
	s           topology.Substation
	volt        ou
	sagUntil    time.Time
	outageUntil time.Time
}

type gateway struct {
	id           string
	topic        string
	meters       []*meterState
	inverters    []*invState
	buf          []*pb.Telemetry
	batchSeq     uint64
	offlineUntil time.Time
	dupLeft      int
	sub          *subState
}

type Engine struct {
	cfg   Config
	pub   Publisher
	label LabelSink
	r     *rand.Rand
	log   *slog.Logger
	Stats Stats

	subs     map[string]*subState
	dcus     []*gateway
	cpms     map[string]*gateway // per substation
	chargers []*chargerState
	pmus     []*pmuState
	pdc      *gateway
	meters   []*meterState
	clouds   map[string]*ou

	freq, freqLast float64
	freqOU         ou
	freqTarget     float64
	freqFaultUntil time.Time
	freqRelease    time.Time

	nextFault time.Time
	labelSeq  int
	trig      chan string
	ctl       chan ChargingLimit
	dts       map[string]*dtState
}

// ChargingLimit is a smart-charging command from the grid side: cap every charger behind
// one transformer at LimitKW until UntilMs (OCPP SetChargingProfile, simplified).
// LimitKW = 0 releases the cap.
type ChargingLimit struct {
	TransformerID string  `json:"transformer_id"`
	LimitKW       float64 `json:"limit_kw"`
	UntilMs       int64   `json:"until_ms"`
	Reason        string  `json:"reason"`
}

// ApplyLimit hands a smart-charging command to the run loop (safe from any goroutine).
func (e *Engine) ApplyLimit(c ChargingLimit) bool {
	select {
	case e.ctl <- c:
		return true
	default:
		return false
	}
}

func New(cfg Config, pub Publisher, label LabelSink, log *slog.Logger) *Engine {
	if cfg.MaxChunk == 0 {
		cfg.MaxChunk = 500
	}
	e := &Engine{
		cfg: cfg, pub: pub, label: label, log: log,
		r:      rand.New(rand.NewPCG(cfg.Seed+7, uint64(time.Now().UnixNano()))),
		subs:   map[string]*subState{},
		cpms:   map[string]*gateway{},
		clouds: map[string]*ou{},
		freq:   50, freqLast: 50,
		freqOU: ou{x: 50, mean: 50, theta: 0.15, sigma: 0.012},
		trig:   make(chan string, 16),
		ctl:    make(chan ChargingLimit, 256),
		dts:    map[string]*dtState{},
	}
	now := time.Now()
	// Sequence numbers start from the wall clock so a restarted simulator
	// never reuses a number the de-duplicator has already seen.
	seq0 := uint64(now.UnixMilli()) * 1000

	for _, s := range cfg.Net.Substations {
		e.subs[s.ID] = &subState{s: s, volt: ou{x: 1, mean: 1, theta: 0.05, sigma: 0.004}}
		if _, ok := e.clouds[s.City]; !ok {
			e.clouds[s.City] = &ou{x: 0.85, mean: 0.85, theta: 0.01, sigma: 0.03}
		}
	}
	dcuByDT := map[string]*gateway{}
	for _, t := range cfg.Net.Transformers {
		g := &gateway{id: "DCU-" + t.ID[3:], topic: "tarang/v1/dcu/" + t.ID, sub: e.subs[t.SubstationID]}
		dcuByDT[t.ID] = g
		e.dts[t.ID] = &dtState{id: t.ID, kva: t.KVA}
		e.dcus = append(e.dcus, g)
	}
	invByID := map[string]*invState{}
	for i := range cfg.Net.Devices {
		d := &cfg.Net.Devices[i]
		if d.Kind == topology.KindInverter {
			iv := &invState{dev: d, city: e.subs[d.SubstationID].s.City, seq: seq0,
				next:   now.Add(time.Duration(e.r.Int64N(int64(cfg.InverterInterval)))),
				energy: registerAt(now, deviceRand(cfg.Seed, d.ID).Float64(), d.RatedKW*0.18)}
			invByID[d.ID] = iv
			dcuByDT[d.TransformerID].inverters = append(dcuByDT[d.TransformerID].inverters, iv)
		}
	}
	for i := range cfg.Net.Devices {
		d := &cfg.Net.Devices[i]
		switch d.Kind {
		case topology.KindMeter:
			// A meter's consumption level and register come from the seed and its id, not from
			// the run: a restarted simulator must look like the same households, or every
			// restart would look like a street full of tampered meters.
			dr := deviceRand(cfg.Seed, d.ID)
			scale := math.Exp(0.35 * dr.NormFloat64())
			m := &meterState{dev: d, seq: seq0, scale: scale,
				next: now.Add(time.Duration(e.r.Int64N(int64(cfg.MeterInterval)))),
				imp:  registerAt(now, dr.Float64(), baseLoadKW(d.Class, 12, false)*scale), lastT: now}
			if d.InverterID != "" {
				m.inv = invByID[d.InverterID]
			}
			m.dt = e.dts[d.TransformerID]
			dcuByDT[d.TransformerID].meters = append(dcuByDT[d.TransformerID].meters, m)
			e.meters = append(e.meters, m)
		case topology.KindCharger:
			c := &chargerState{dev: d, seq: seq0, state: pb.ChargerState_CHARGER_STATE_AVAILABLE,
				since: now, lastT: now, energy: e.r.Float64() * 5000,
				nextReport: now.Add(time.Duration(e.r.Int64N(int64(10 * time.Second))))}
			c.dt = e.dts[d.TransformerID]
			if c.dt != nil {
				c.dt.chargers = append(c.dt.chargers, c)
			}
			e.chargers = append(e.chargers, c)
			if _, ok := e.cpms[d.SubstationID]; !ok {
				e.cpms[d.SubstationID] = &gateway{id: "CPMS-" + d.SubstationID[3:],
					topic: "tarang/v1/cpms/" + d.SubstationID, sub: e.subs[d.SubstationID]}
			}
		case topology.KindPMU:
			sub := e.subs[d.SubstationID]
			e.pmus = append(e.pmus, &pmuState{dev: d, sub: sub, seq: seq0, kv: sub.s.NominalKV})
		}
	}
	e.pdc = &gateway{id: "PDC-SLDC", topic: "tarang/v1/pdc/SLDC"}
	e.scheduleFault(now)
	return e
}

// Run ticks every 100 ms until ctx is cancelled.
func (e *Engine) Run(ctx context.Context) error {
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	pmuEvery := time.Second / time.Duration(max(1, e.cfg.PMUHz))
	var lastPMU, lastFlush, last time.Time
	last = time.Now()
	for {
		select {
		case <-ctx.Done():
			return nil
		case c := <-e.ctl:
			if d := e.dts[c.TransformerID]; d != nil {
				d.limitKW, d.limitUntil = c.LimitKW, time.UnixMilli(c.UntilMs)
				e.log.Info("smart charging", "transformer", c.TransformerID, "limit_kw", c.LimitKW, "reason", c.Reason)
			}
		case f := <-e.trig:
			if l, ok := e.Inject(f, time.Now()); ok {
				e.log.Info("fault triggered on request", "fault", l.Fault, "entity", l.EntityID)
			} else {
				e.log.Warn("fault could not be injected now", "fault", f)
			}
		case now := <-tick.C:
			dt := now.Sub(last).Seconds()
			last = now
			e.stepGrid(now, dt)
			e.maybeFault(now)
			if now.Sub(lastPMU) >= pmuEvery-5*time.Millisecond {
				e.samplePMUs(now, now.Sub(lastPMU).Seconds())
				lastPMU = now
			}
			e.sampleMeters(now)
			e.stepChargers(now, dt)
			if now.Sub(lastFlush) >= e.cfg.FlushInterval {
				e.flush(now)
				lastFlush = now
			}
		}
	}
}

func (e *Engine) tod(now time.Time) float64 { return hourOfDay(now.Add(e.cfg.TODOffset)) }

func (e *Engine) stepGrid(now time.Time, dt float64) {
	e.freqLast = e.freq
	base := e.freqOU.step(e.r, dt)
	if now.Before(e.freqFaultUntil) {
		// First-order approach to the fault target, ~1 s time constant.
		e.freq += (e.freqTarget - e.freq) * math.Min(1, dt/1.0)
	} else if now.Before(e.freqRelease) {
		e.freq += (base - e.freq) * math.Min(1, dt/2.0)
	} else {
		e.freq = clampF(base, 49.93, 50.04)
	}
	for _, s := range e.subs {
		s.volt.step(e.r, dt)
	}
	for _, c := range e.clouds {
		c.x = clampF(c.step(e.r, dt), 0.25, 1.0)
	}
}

func (e *Engine) samplePMUs(now time.Time, dt float64) {
	if dt <= 0 || dt > 1 {
		dt = 0.1
	}
	rocof := (e.freq - e.freqLast) / math.Max(dt, 0.05)
	items := make([]*pb.Telemetry, 0, len(e.pmus))
	for _, p := range e.pmus {
		v := clampF(p.sub.volt.x, 0.94, 1.06)
		switch {
		case now.Before(p.sub.outageUntil):
			v = 0.003 * e.r.Float64()
		case now.Before(p.sub.sagUntil):
			v = 0.84 + 0.02*e.r.Float64()
		}
		p.seq++
		items = append(items, &pb.Telemetry{
			DeviceId: p.dev.ID, Kind: pb.DeviceKind_DEVICE_KIND_PMU, Seq: p.seq,
			EventTimeMs: now.UnixMilli(), SubstationId: p.dev.SubstationID, SentTimeMs: now.UnixMilli(),
			Payload: &pb.Telemetry_Phasor{Phasor: &pb.PhasorSample{
				FrequencyHz: round3(e.freq + 0.0015*e.r.NormFloat64()),
				VoltagePu:   round4(v), RocofHzS: round3(rocof), NominalKv: p.kv,
			}},
		})
	}
	e.pdc.buf = append(e.pdc.buf, items...)
	e.publish(e.pdc, now) // PMU data is never held back
}

func (e *Engine) solarKW(iv *invState, now time.Time) float64 {
	return iv.dev.RatedKW * 0.8 * solarShape(e.tod(now)) * e.clouds[iv.city].x
}

func (e *Engine) sampleMeters(now time.Time) {
	h := e.tod(now)
	summer := isSummer(now)
	for _, g := range e.dcus {
		out := now.Before(g.sub.outageUntil)
		for _, iv := range g.inverters {
			if now.Before(iv.next) {
				continue
			}
			// Devices sample on their own clock at exact intervals: stamp the reading with
			// its scheduled time, not with the simulator tick that noticed it was due.
			ts := iv.next
			iv.next = iv.next.Add(e.cfg.InverterInterval)
			if out {
				iv.lastT = ts
				continue // anti-islanding: inverter trips with the grid
			}
			p := math.Max(0, e.solarKW(iv, ts)*(1+0.03*e.r.NormFloat64()))
			if now.Before(iv.degradedUntil) {
				p *= 0.35
			}
			if !iv.lastT.IsZero() {
				iv.energy += p * ts.Sub(iv.lastT).Hours()
			}
			iv.lastT = ts
			iv.seq++
			g.buf = append(g.buf, &pb.Telemetry{
				DeviceId: iv.dev.ID, Kind: pb.DeviceKind_DEVICE_KIND_INVERTER, Seq: iv.seq,
				EventTimeMs: ts.UnixMilli(), SubstationId: iv.dev.SubstationID,
				FeederId: iv.dev.FeederID, TransformerId: iv.dev.TransformerID,
				Payload: &pb.Telemetry_Inverter{Inverter: &pb.InverterReading{
					AcPowerKw: round3(p), EnergyKwh: round3(iv.energy), DcVoltageV: round3(380 + 20*e.r.Float64()),
					RatedKw: iv.dev.RatedKW,
				}},
			})
		}
		for _, m := range g.meters {
			if now.Before(m.next) {
				continue
			}
			ts := m.next
			m.next = m.next.Add(e.cfg.MeterInterval)
			if out {
				m.lastT = ts
				continue // no supply, no reading
			}
			load := baseLoadKW(m.dev.Class, h, summer) * m.scale * (1 + 0.12*e.r.NormFloat64())
			if m.dev.Class == "home" && e.r.Float64() < 0.04 {
				load += 1.5 // kettle, iron, water pump
			}
			load = math.Max(0.05, load)
			if m.dt != nil && now.Before(m.dt.overloadUntil) {
				load *= m.dt.heatFactor // heat wave: every air conditioner on the street at once
			}
			if now.Before(m.bypassUntil) {
				load *= 0.15 // most of the load wired around the meter
			}
			p := load
			if m.inv != nil {
				p -= e.solarKW(m.inv, ts)
			}
			if now.Before(m.reverseUntil) {
				p = -(0.5 + e.r.Float64()) // tampered: register runs backwards
			}
			hrs := ts.Sub(m.lastT).Hours()
			if p >= 0 {
				m.imp += p * hrs
			} else {
				m.exp += -p * hrs
			}
			m.lastT = ts
			if m.dt != nil {
				m.dt.netKW += p - m.lastP
			}
			m.lastP = p
			// Voltage at the meter falls with transformer loading (and rises when solar pushes
			// power back); a failed regulator stuck at full boost lifts everything by ~16%.
			v := 230 * clampF(g.sub.volt.x, 0.94, 1.06) * (1 - 0.01*e.r.Float64()) * (1 - 0.07*m.dt.loading())
			if m.dt != nil && now.Before(m.dt.tapUntil) {
				v *= 1.16
			}
			if now.Before(g.sub.sagUntil) {
				v *= 0.85
			}
			m.seq++
			g.buf = append(g.buf, &pb.Telemetry{
				DeviceId: m.dev.ID, Kind: pb.DeviceKind_DEVICE_KIND_METER, Seq: m.seq,
				EventTimeMs: ts.UnixMilli(), SubstationId: m.dev.SubstationID,
				FeederId: m.dev.FeederID, TransformerId: m.dev.TransformerID,
				Payload: &pb.Telemetry_Meter{Meter: &pb.MeterReading{
					ActivePowerKw: round3(p), EnergyImportKwh: round3(m.imp), EnergyExportKwh: round3(m.exp),
					VoltageV: round3(v), CurrentA: round3(math.Abs(p) * 1000 / v), CoverOpen: now.Before(m.coverUntil),
				}},
			})
		}
	}
}

// arrivalsPerHour is the mean EV arrival rate at one charger.
func arrivalsPerHour(site string, h float64) float64 {
	switch site {
	case "highway":
		return 1.2 + 0.8*window(h, 6, 22)
	case "mall":
		return 0.1 + 2.0*window(h, 10.5, 22)
	case "depot":
		return 0.3 + 1.5*window(h, 22, 30) + 1.5*window(h, -2, 5) + 0.8*bump(h, 14, 1.5)
	default:
		return 0.05 + 0.6*window(h, 18, 23.5)
	}
}

func (c *chargerState) limit(now time.Time) float64 {
	if c.dt == nil || c.dt.limitKW <= 0 || !now.Before(c.dt.limitUntil) {
		return 0
	}
	return c.dt.limitKW
}

func (e *Engine) stepChargers(now time.Time, dt float64) {
	h := e.tod(now)
	for _, d := range e.dts {
		d.evKW = 0
	}
	for _, c := range e.chargers {
		if now.Before(e.subs[c.dev.SubstationID].outageUntil) {
			c.lastT = now
			continue
		}
		changed := false
		set := func(s pb.ChargerState) {
			if c.state != s {
				c.state, c.since, changed = s, now, true
			}
		}
		switch {
		case !c.faultUntil.IsZero():
			if now.Before(c.faultUntil) {
				set(pb.ChargerState_CHARGER_STATE_FAULTED)
				c.power = 0
			} else {
				c.faultUntil, c.errorCode = time.Time{}, ""
				set(pb.ChargerState_CHARGER_STATE_AVAILABLE)
			}
		case !c.stuckUntil.IsZero():
			if now.Before(c.stuckUntil) {
				set(pb.ChargerState_CHARGER_STATE_CHARGING)
				c.power = 0
			} else {
				c.stuckUntil = time.Time{}
				set(pb.ChargerState_CHARGER_STATE_FINISHING)
				c.phaseEnd = now.Add(20 * time.Second)
			}
		case c.handshakeLeft > 0:
			if now.After(c.phaseEnd) {
				if c.state == pb.ChargerState_CHARGER_STATE_PREPARING {
					set(pb.ChargerState_CHARGER_STATE_AVAILABLE)
					c.handshakeLeft--
					c.phaseEnd = now.Add(25 * time.Second)
				} else {
					set(pb.ChargerState_CHARGER_STATE_PREPARING)
					c.phaseEnd = now.Add(15 * time.Second)
				}
			}
		default:
			switch c.state {
			case pb.ChargerState_CHARGER_STATE_AVAILABLE, pb.ChargerState_CHARGER_STATE_FAULTED:
				if e.r.Float64() < arrivalsPerHour(c.dev.SiteType, h)*dt/3600 {
					set(pb.ChargerState_CHARGER_STATE_PREPARING)
					c.phaseEnd = now.Add(time.Duration(10+e.r.IntN(30)) * time.Second)
					c.need = 8 + e.r.Float64()*30
					c.accept = []float64{3.3, 7.4, 7.4, 25, 50, 50, 100}[e.r.IntN(7)]
				} else if c.state == pb.ChargerState_CHARGER_STATE_FAULTED {
					set(pb.ChargerState_CHARGER_STATE_AVAILABLE)
				}
			case pb.ChargerState_CHARGER_STATE_PREPARING:
				if now.After(c.phaseEnd) {
					set(pb.ChargerState_CHARGER_STATE_CHARGING)
				}
			case pb.ChargerState_CHARGER_STATE_CHARGING:
				c.power = math.Min(c.dev.MaxPowerKW, c.accept) * (0.9 + 0.1*e.r.Float64())
				if lim := c.limit(now); lim > 0 {
					c.power = math.Min(c.power, lim)
				}
				c.need -= c.power * dt / 3600
				if c.need <= 0 {
					set(pb.ChargerState_CHARGER_STATE_FINISHING)
					c.phaseEnd = now.Add(20 * time.Second)
				}
			case pb.ChargerState_CHARGER_STATE_FINISHING:
				c.power = 0
				if now.After(c.phaseEnd) {
					set(pb.ChargerState_CHARGER_STATE_AVAILABLE)
				}
			}
		}
		if c.state != pb.ChargerState_CHARGER_STATE_CHARGING {
			c.power = 0
		}
		c.energy += c.power * now.Sub(c.lastT).Hours()
		c.lastT = now
		if c.dt != nil {
			c.dt.evKW += c.power
		}
		if changed || now.After(c.nextReport) {
			every := 60 * time.Second
			if c.state == pb.ChargerState_CHARGER_STATE_CHARGING {
				every = 10 * time.Second
			}
			c.nextReport = now.Add(every)
			c.seq++
			g := e.cpms[c.dev.SubstationID]
			g.buf = append(g.buf, &pb.Telemetry{
				DeviceId: c.dev.ID, Kind: pb.DeviceKind_DEVICE_KIND_CHARGER, Seq: c.seq,
				EventTimeMs: now.UnixMilli(), SubstationId: c.dev.SubstationID,
				FeederId: c.dev.FeederID, TransformerId: c.dev.TransformerID,
				Payload: &pb.Telemetry_Charger{Charger: &pb.ChargerStatus{
					State: c.state, PowerKw: round3(c.power), EnergyKwh: round3(c.energy),
					ErrorCode: c.errorCode, MaxPowerKw: c.dev.MaxPowerKW, PowerLimitKw: c.limit(now),
				}},
			})
		}
	}
}

func (e *Engine) flush(now time.Time) {
	for _, g := range e.dcus {
		e.publish(g, now)
	}
	for _, g := range e.cpms {
		e.publish(g, now)
	}
}

// publish sends a gateway's buffer unless the gateway is offline, in which
// case readings stay buffered and go out in one burst when it returns.
func (e *Engine) publish(g *gateway, now time.Time) {
	if len(g.buf) == 0 {
		return
	}
	if now.Before(g.offlineUntil) || (g.sub != nil && now.Before(g.sub.outageUntil)) {
		e.Stats.Buffered.Store(int64(len(g.buf)))
		return
	}
	sent := now.UnixMilli()
	for start := 0; start < len(g.buf); start += e.cfg.MaxChunk {
		end := min(start+e.cfg.MaxChunk, len(g.buf))
		for _, t := range g.buf[start:end] {
			t.SentTimeMs = sent
		}
		g.batchSeq++
		b := &pb.TelemetryBatch{GatewayId: g.id, BatchSeq: g.batchSeq, Items: g.buf[start:end]}
		copies := 1
		if g.dupLeft > 0 {
			copies = 2 // QoS 1 redelivery after a flaky link: same batch twice
			g.dupLeft--
		}
		for k := 0; k < copies; k++ {
			if err := e.pub.PublishBatch(g.topic, b); err != nil {
				e.Stats.PubErrors.Add(1)
				e.log.Warn("publish failed; keeping buffer", "gateway", g.id, "err", err)
				g.buf = g.buf[start:]
				return
			}
		}
		e.Stats.Batches.Add(1)
		e.Stats.Readings.Add(int64(end - start))
	}
	g.buf = g.buf[:0]
}

// ---- fault injection ----

var faultWeights = []struct {
	name string
	w    float64
}{
	{"UNDER_FREQUENCY", 1}, {"OVER_FREQUENCY", 1}, {"VOLTAGE_SAG", 2}, {"SUBSTATION_OUTAGE", 1},
	{"BACKHAUL_LOSS", 2}, {"DUPLICATE_BATCH", 2}, {"TAMPER_COVER", 2}, {"TAMPER_REVERSE_FLOW", 2},
	{"TAMPER_BYPASS", 1}, {"CHARGER_FAULT", 2}, {"CHARGER_STUCK", 1}, {"HANDSHAKE_FAILURES", 1},
	{"TRANSFORMER_OVERLOAD", 2}, {"TAP_FAULT", 1}, {"INVERTER_DEGRADED", 2},
}

func (e *Engine) scheduleFault(now time.Time) {
	if e.cfg.FaultEvery <= 0 {
		e.nextFault = time.Time{}
		return
	}
	gap := time.Duration(e.r.ExpFloat64() * float64(e.cfg.FaultEvery))
	e.nextFault = now.Add(max(gap, 5*time.Second))
}

func (e *Engine) maybeFault(now time.Time) {
	if e.nextFault.IsZero() || now.Before(e.nextFault) {
		return
	}
	e.scheduleFault(now)
	var total float64
	for _, f := range faultWeights {
		total += f.w
	}
	x := e.r.Float64() * total
	for _, f := range faultWeights {
		if x -= f.w; x < 0 {
			if l, ok := e.Inject(f.name, now); ok {
				e.log.Info("fault injected", "fault", l.Fault, "entity", l.EntityID, "until", time.UnixMilli(l.EndMs).Format(time.TimeOnly))
			}
			return
		}
	}
}

func (e *Engine) pickSub() *subState {
	for k := 0; k < 20; k++ {
		s := e.subs[e.cfg.Net.Substations[e.r.IntN(len(e.cfg.Net.Substations))].ID]
		if s.sagUntil.Before(time.Now()) && s.outageUntil.Before(time.Now()) {
			return s
		}
	}
	return nil
}

// Trigger asks the run loop to inject a fault (safe from any goroutine).
func (e *Engine) Trigger(fault string) bool {
	select {
	case e.trig <- fault:
		return true
	default:
		return false
	}
}

// Inject starts one named fault now and records its label. It is exported so
// the chaos and accuracy scripts can trigger specific faults on demand.
func (e *Engine) Inject(fault string, now time.Time) (Label, bool) {
	l := Label{Fault: fault, StartMs: now.UnixMilli()}
	until := func(d time.Duration) time.Time { t := now.Add(d); l.EndMs = t.UnixMilli(); return t }
	switch fault {
	case "UNDER_FREQUENCY", "OVER_FREQUENCY":
		if now.Before(e.freqRelease) {
			return l, false
		}
		e.freqTarget = 49.80
		if fault == "OVER_FREQUENCY" {
			e.freqTarget = 50.13
		}
		hold := time.Duration(6+e.r.IntN(5)) * time.Second
		e.freqFaultUntil = until(hold)
		// Recovery plus a quiet gap, so two excursions are two events and not one long one.
		e.freqRelease = e.freqFaultUntil.Add(30 * time.Second)
		l.EntityType, l.EntityID, l.SubstationID = "grid", "GRID", ""
	case "VOLTAGE_SAG":
		s := e.pickSub()
		if s == nil {
			return l, false
		}
		s.sagUntil = until(time.Duration(3+e.r.IntN(4)) * time.Second)
		l.EntityType, l.EntityID, l.SubstationID = "substation", s.s.ID, s.s.ID
	case "SUBSTATION_OUTAGE":
		s := e.pickSub()
		if s == nil {
			return l, false
		}
		s.outageUntil = until(time.Duration(30+e.r.IntN(40)) * time.Second)
		l.EntityType, l.EntityID, l.SubstationID = "substation", s.s.ID, s.s.ID
	case "BACKHAUL_LOSS":
		g := e.dcus[e.r.IntN(len(e.dcus))]
		if now.Before(g.offlineUntil) {
			return l, false
		}
		g.offlineUntil = until(time.Duration(3+e.r.IntN(6)) * time.Minute)
		l.EntityType, l.EntityID, l.SubstationID = "gateway", g.id, g.sub.s.ID
		l.Note = "readings buffered, then uploaded late in one burst"
	case "DUPLICATE_BATCH":
		g := e.dcus[e.r.IntN(len(e.dcus))]
		g.dupLeft = 3
		until(3 * e.cfg.FlushInterval)
		l.EntityType, l.EntityID, l.SubstationID = "gateway", g.id, g.sub.s.ID
	case "TAMPER_COVER", "TAMPER_REVERSE_FLOW", "TAMPER_BYPASS":
		var m *meterState
		for k := 0; k < 50 && m == nil; k++ {
			c := e.meters[e.r.IntN(len(e.meters))]
			busy := now.Before(c.coverUntil) || now.Before(c.reverseUntil) || now.Before(c.bypassUntil)
			if busy || now.Before(e.subs[c.dev.SubstationID].outageUntil) {
				continue
			}
			if fault == "TAMPER_REVERSE_FLOW" && c.dev.NetMetered {
				continue
			}
			if fault == "TAMPER_BYPASS" && c.dev.NetMetered {
				continue // solar makes consumption drops ambiguous; keep labels clean
			}
			m = c
		}
		if m == nil {
			return l, false
		}
		switch fault {
		case "TAMPER_COVER":
			m.coverUntil = until(2 * time.Minute)
		case "TAMPER_REVERSE_FLOW":
			m.reverseUntil = until(5 * time.Minute)
		default:
			m.bypassUntil = until(4 * e.cfg.TamperWindow)
		}
		l.EntityType, l.EntityID, l.SubstationID = "meter", m.dev.ID, m.dev.SubstationID
	case "TRANSFORMER_OVERLOAD":
		// Prefer a transformer with chargers behind it (a depot): the case smart charging is for.
		var d *dtState
		for k := 0; k < 60 && d == nil; k++ {
			x := e.dts[e.cfg.Net.Transformers[e.r.IntN(len(e.cfg.Net.Transformers))].ID]
			if now.Before(x.overloadUntil) || now.Before(x.tapUntil) || now.Before(e.subs[e.dtSub(x.id)].outageUntil) {
				continue
			}
			if len(x.chargers) >= 3 || (len(x.chargers) >= 1 && k > 30) || k > 50 {
				d = x
			}
		}
		if d == nil {
			return l, false
		}
		d.overloadUntil = until(8 * time.Minute)
		// With enough charging behind the transformer, households go to ~70% of the rating and
		// the EVs plugging in on top tip it over (the case smart charging can fix). Without, the
		// heat wave alone takes households to ~115%: still a real overload, labelled as one.
		evCap := 0.0
		for _, c := range d.chargers {
			evCap += c.dev.MaxPowerKW
		}
		target := 1.15
		if evCap >= 0.45*d.kva*0.9 {
			target = 0.70
		}
		d.heatFactor = clampF(target*d.kva*0.9/math.Max(1, d.netKW), 1.5, 15)
		// Every vehicle at the depot plugs in at once, wanting a full charge.
		for _, c := range d.chargers {
			if c.faultUntil.IsZero() && c.stuckUntil.IsZero() && c.handshakeLeft == 0 {
				c.state, c.since = pb.ChargerState_CHARGER_STATE_CHARGING, now
				c.need, c.accept = 60, 250
				c.nextReport = now
			}
		}
		l.EntityType, l.EntityID, l.SubstationID = "transformer", d.id, e.dtSub(d.id)
		l.Note = fmt.Sprintf("%d chargers", len(d.chargers))
	case "TAP_FAULT":
		x := e.dts[e.cfg.Net.Transformers[e.r.IntN(len(e.cfg.Net.Transformers))].ID]
		if now.Before(x.overloadUntil) || now.Before(x.tapUntil) || now.Before(e.subs[e.dtSub(x.id)].outageUntil) {
			return l, false
		}
		x.tapUntil = until(6 * time.Minute)
		l.EntityType, l.EntityID, l.SubstationID = "transformer", x.id, e.dtSub(x.id)
	case "INVERTER_DEGRADED":
		// Only in daylight: an inverter producing nothing at night is not news.
		if solarShape(e.tod(now)) < 0.35 {
			return l, false
		}
		var iv *invState
		for k := 0; k < 30 && iv == nil; k++ {
			g := e.dcus[e.r.IntN(len(e.dcus))]
			if len(g.inverters) > 0 && !now.Before(g.sub.outageUntil) {
				x := g.inverters[e.r.IntN(len(g.inverters))]
				if !now.Before(x.degradedUntil) {
					iv = x
				}
			}
		}
		if iv == nil {
			return l, false
		}
		iv.degradedUntil = until(5 * e.cfg.TamperWindow)
		l.EntityType, l.EntityID, l.SubstationID = "inverter", iv.dev.ID, iv.dev.SubstationID
	case "CHARGER_FAULT", "CHARGER_STUCK", "HANDSHAKE_FAILURES":
		var c *chargerState
		for k := 0; k < 50 && c == nil; k++ {
			x := e.chargers[e.r.IntN(len(e.chargers))]
			if x.faultUntil.IsZero() && x.stuckUntil.IsZero() && x.handshakeLeft == 0 &&
				!now.Before(e.subs[x.dev.SubstationID].outageUntil) {
				c = x
			}
		}
		if c == nil {
			return l, false
		}
		switch fault {
		case "CHARGER_FAULT":
			c.faultUntil = until(3 * time.Minute)
			c.errorCode = []string{"GroundFailure", "OverTemperature", "PowerMeterFailure", "ConnectorLockFailure"}[e.r.IntN(4)]
		case "CHARGER_STUCK":
			c.stuckUntil = until(8 * time.Minute)
		default:
			c.handshakeLeft = 4
			c.phaseEnd = now
			c.state = pb.ChargerState_CHARGER_STATE_AVAILABLE
			until(4 * 40 * time.Second)
		}
		l.EntityType, l.EntityID, l.SubstationID = "charger", c.dev.ID, c.dev.SubstationID
	default:
		return l, false
	}
	e.labelSeq++
	l.LabelID = fmt.Sprintf("L-%d-%04d", now.Unix(), e.labelSeq)
	e.Stats.Faults.Add(1)
	if e.label != nil {
		e.label.Label(l)
	}
	return l, true
}

// deviceRand is a random source that depends only on the seed and the device id.
func deviceRand(seed uint64, id string) *rand.Rand {
	h := fnv.New64a()
	_, _ = h.Write([]byte(id))
	return rand.New(rand.NewPCG(seed, h.Sum64()))
}

// registerAt is a plausible cumulative register value: a per-device offset plus the energy
// an average load would have accumulated since 2025-01-01. It keeps increasing across
// simulator restarts instead of jumping to a new random value.
func registerAt(now time.Time, u, avgKW float64) float64 {
	epoch := time.Date(2025, 1, 1, 0, 0, 0, 0, IST)
	return 500*u + now.Sub(epoch).Hours()*avgKW
}

func (e *Engine) dtSub(dtID string) string {
	for _, t := range e.cfg.Net.Transformers {
		if t.ID == dtID {
			return t.SubstationID
		}
	}
	return ""
}

func round3(v float64) float64 { return math.Round(v*1000) / 1000 }
func round4(v float64) float64 { return math.Round(v*10000) / 10000 }
