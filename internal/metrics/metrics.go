// Package metrics counts requests and prints the totals in the text format that
// Prometheus reads.
package metrics

import (
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

var buckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

type hist struct {
	counts []uint64 // one per bucket, not cumulative, with a last one for the rest
	sum    float64
	n      uint64
}

// Metrics is safe for use by many goroutines.
type Metrics struct {
	mu       sync.Mutex
	requests map[[3]string]uint64 // route, client, status
	limited  map[[2]string]uint64 // route, client
	retries  map[string]uint64
	times    map[string]*hist
}

// New makes an empty set.
func New() *Metrics {
	return &Metrics{requests: map[[3]string]uint64{}, limited: map[[2]string]uint64{}, retries: map[string]uint64{}, times: map[string]*hist{}}
}

// Request counts one finished request.
func (m *Metrics) Request(route, client string, status int, took time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests[[3]string{route, client, strconv.Itoa(status)}]++
	h := m.times[route]
	if h == nil {
		h = &hist{counts: make([]uint64, len(buckets)+1)}
		m.times[route] = h
	}
	i, _ := slices.BinarySearch(buckets, took.Seconds())
	h.counts[i]++
	h.sum += took.Seconds()
	h.n++
}

// Limited counts a request refused for going over its rate.
func (m *Metrics) Limited(route, client string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.limited[[2]string{route, client}]++
}

// Retry counts a request sent again to another upstream.
func (m *Metrics) Retry(route string) { m.mu.Lock(); defer m.mu.Unlock(); m.retries[route]++ }

// Gauge is a value read at the moment of printing.
type Gauge struct {
	Name, Help string
	Values     []Sample
}

// Sample is one labelled value.
type Sample struct {
	Labels [][2]string
	Value  float64
}

var escape = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

func labels(kv ...[2]string) string {
	if len(kv) == 0 {
		return ""
	}
	parts := make([]string, len(kv))
	for i, p := range kv {
		parts[i] = p[0] + `="` + escape.Replace(p[1]) + `"`
	}
	return "{" + strings.Join(parts, ",") + "}"
}

// Write prints everything, in a fixed order.
func (m *Metrics) Write(w io.Writer, gauges ...Gauge) {
	m.mu.Lock()
	defer m.mu.Unlock()
	head := func(name, help, kind string) {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind)
	}
	head("gateway_requests_total", "Requests finished, by route, client and status.", "counter")
	keys := slices.SortedFunc(maps.Keys(m.requests), func(a, b [3]string) int { return slices.Compare(a[:], b[:]) })
	for _, k := range keys {
		fmt.Fprintf(w, "gateway_requests_total%s %d\n", labels([2]string{"route", k[0]}, [2]string{"client", k[1]}, [2]string{"status", k[2]}), m.requests[k])
	}
	head("gateway_rate_limited_total", "Requests refused for going over the rate.", "counter")
	lk := slices.SortedFunc(maps.Keys(m.limited), func(a, b [2]string) int { return slices.Compare(a[:], b[:]) })
	for _, k := range lk {
		fmt.Fprintf(w, "gateway_rate_limited_total%s %d\n", labels([2]string{"route", k[0]}, [2]string{"client", k[1]}), m.limited[k])
	}
	head("gateway_retries_total", "Requests sent again to another upstream.", "counter")
	for _, r := range slices.Sorted(maps.Keys(m.retries)) {
		fmt.Fprintf(w, "gateway_retries_total%s %d\n", labels([2]string{"route", r}), m.retries[r])
	}
	head("gateway_request_seconds", "Time to answer, by route.", "histogram")
	for _, r := range slices.Sorted(maps.Keys(m.times)) {
		h, total := m.times[r], uint64(0)
		for i, b := range buckets {
			total += h.counts[i]
			fmt.Fprintf(w, "gateway_request_seconds_bucket%s %d\n", labels([2]string{"route", r}, [2]string{"le", strconv.FormatFloat(b, 'g', -1, 64)}), total)
		}
		fmt.Fprintf(w, "gateway_request_seconds_bucket%s %d\n", labels([2]string{"route", r}, [2]string{"le", "+Inf"}), h.n)
		fmt.Fprintf(w, "gateway_request_seconds_sum%s %g\n", labels([2]string{"route", r}), h.sum)
		fmt.Fprintf(w, "gateway_request_seconds_count%s %d\n", labels([2]string{"route", r}), h.n)
	}
	for _, g := range gauges {
		head(g.Name, g.Help, "gauge")
		for _, s := range g.Values {
			fmt.Fprintf(w, "%s%s %g\n", g.Name, labels(s.Labels...), s.Value)
		}
	}
}
