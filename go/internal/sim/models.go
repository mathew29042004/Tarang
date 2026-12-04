package sim

import (
	"math"
	"math/rand/v2"
	"time"
)

// IST is India Standard Time. Load and solar profiles follow local time.
var IST = time.FixedZone("IST", 5*3600+1800)

// hourOfDay returns the IST hour as a float in [0, 24).
func hourOfDay(t time.Time) float64 {
	l := t.In(IST)
	return float64(l.Hour()) + float64(l.Minute())/60 + float64(l.Second())/3600
}

// bump is a smooth peak centred on c with half-width w, wrapping round midnight.
func bump(h, c, w float64) float64 {
	d := math.Abs(h - c)
	if d > 12 {
		d = 24 - d
	}
	return math.Exp(-(d / w) * (d / w))
}

// window is ~1 between from and to with soft edges.
func window(h, from, to float64) float64 {
	s := func(x float64) float64 { return 1 / (1 + math.Exp(-x*4)) }
	return s(h-from) * s(to-h)
}

// isSummer is March to June, when air-conditioning drives afternoon load.
func isSummer(t time.Time) bool {
	m := t.In(IST).Month()
	return m >= time.March && m <= time.June
}

// baseLoadKW is the expected demand of one consumer before noise.
func baseLoadKW(class string, h float64, summer bool) float64 {
	switch class {
	case "factory":
		return 3 + 14*window(h, 6, 22) - 4*bump(h, 13, 0.6) // lunch dip
	case "shop":
		return 0.3 + 1.8*window(h, 9.5, 21.5) + 0.6*bump(h, 19.5, 1.5)
	default:
		l := 0.18 + 0.5*bump(h, 7.5, 1.2) + 1.3*bump(h, 20.5, 1.8)
		if summer {
			l += 0.7*bump(h, 15, 2.5) + 0.6*bump(h, 0.5, 2.5)
		} else {
			l += 0.25 * bump(h, 15, 2.5)
		}
		return l
	}
}

// solarShape is the clear-sky output fraction for a fixed rooftop panel in
// Tamil Nadu (sunrise ~06:12, sunset ~18:12 IST, close to the equator so the
// day length varies little over the year).
func solarShape(h float64) float64 {
	const rise, set = 6.2, 18.2
	if h <= rise || h >= set {
		return 0
	}
	return math.Pow(math.Sin(math.Pi*(h-rise)/(set-rise)), 1.3)
}

// ou is a mean-reverting random walk (Ornstein-Uhlenbeck process).
type ou struct {
	x, mean, theta, sigma float64
}

func (o *ou) step(r *rand.Rand, dt float64) float64 {
	o.x += o.theta*(o.mean-o.x)*dt + o.sigma*math.Sqrt(dt)*r.NormFloat64()
	return o.x
}

func clampF(v, lo, hi float64) float64 {
	return math.Max(lo, math.Min(hi, v))
}
