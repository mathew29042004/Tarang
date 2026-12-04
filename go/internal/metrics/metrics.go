// Package metrics is a deliberately tiny Prometheus text-format exporter:
// counters, gauges and fixed-bucket histograms, enough for the bridge and the
// simulator without pulling in the full client library.
package metrics

import (
	"fmt"
	"math"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

type Registry struct {
	mu    sync.Mutex
	items map[string]writer
}

type writer interface{ write(sb *strings.Builder) }

func NewRegistry() *Registry { return &Registry{items: map[string]writer{}} }

type Counter struct {
	name, help string
	v          atomic.Int64
}

func (c *Counter) Add(n int64) { c.v.Add(n) }
func (c *Counter) Inc()        { c.v.Add(1) }
func (c *Counter) write(sb *strings.Builder) {
	fmt.Fprintf(sb, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", c.name, c.help, c.name, c.name, c.v.Load())
}

type Gauge struct {
	name, help string
	fn         func() float64
}

func (g *Gauge) write(sb *strings.Builder) {
	fmt.Fprintf(sb, "# HELP %s %s\n# TYPE %s gauge\n%s %g\n", g.name, g.help, g.name, g.name, g.fn())
}

type Histogram struct {
	name, help string
	bounds     []float64
	mu         sync.Mutex
	counts     []uint64
	sum        float64
	n          uint64
}

func (h *Histogram) Observe(v float64) {
	h.mu.Lock()
	i := sort.SearchFloat64s(h.bounds, v)
	h.counts[i]++
	h.sum += v
	h.n++
	h.mu.Unlock()
}

// Quantile estimates a quantile from the buckets (upper bound of the bucket).
func (h *Histogram) Quantile(q float64) float64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.n == 0 {
		return math.NaN()
	}
	target := uint64(math.Ceil(q * float64(h.n)))
	var acc uint64
	for i, c := range h.counts {
		acc += c
		if acc >= target {
			if i < len(h.bounds) {
				return h.bounds[i]
			}
			return math.Inf(1)
		}
	}
	return math.Inf(1)
}

func (h *Histogram) write(sb *strings.Builder) {
	h.mu.Lock()
	defer h.mu.Unlock()
	fmt.Fprintf(sb, "# HELP %s %s\n# TYPE %s histogram\n", h.name, h.help, h.name)
	var acc uint64
	for i, b := range h.bounds {
		acc += h.counts[i]
		fmt.Fprintf(sb, "%s_bucket{le=\"%g\"} %d\n", h.name, b, acc)
	}
	fmt.Fprintf(sb, "%s_bucket{le=\"+Inf\"} %d\n%s_sum %g\n%s_count %d\n", h.name, h.n, h.name, h.sum, h.name, h.n)
}

func (r *Registry) add(name string, w writer) {
	r.mu.Lock()
	r.items[name] = w
	r.mu.Unlock()
}

func (r *Registry) Counter(name, help string) *Counter {
	c := &Counter{name: name, help: help}
	r.add(name, c)
	return c
}

func (r *Registry) Gauge(name, help string, fn func() float64) {
	r.add(name, &Gauge{name: name, help: help, fn: fn})
}

// Histogram with bucket upper bounds in ascending order.
func (r *Registry) Histogram(name, help string, bounds []float64) *Histogram {
	h := &Histogram{name: name, help: help, bounds: bounds, counts: make([]uint64, len(bounds)+1)}
	r.add(name, h)
	return h
}

// LatencyBuckets are in seconds, from 1 ms to 10 min.
var LatencyBuckets = []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600}

func (r *Registry) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	r.mu.Lock()
	names := make([]string, 0, len(r.items))
	for n := range r.items {
		names = append(names, n)
	}
	r.mu.Unlock()
	sort.Strings(names)
	var sb strings.Builder
	for _, n := range names {
		r.mu.Lock()
		it := r.items[n]
		r.mu.Unlock()
		it.write(&sb)
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = w.Write([]byte(sb.String()))
}
