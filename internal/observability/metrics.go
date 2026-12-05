// Package observability provides lock-free metrics primitives, logging setup
// and the HTTP monitoring API/dashboard.
package observability

import (
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// Histogram records latencies in exponentially sized buckets (growth factor
// 1.1, ~5% relative error) from 1µs to ~100s using only atomic adds.
type Histogram struct {
	counts [numBuckets]atomic.Uint64
	total  atomic.Uint64
	sumNs  atomic.Uint64
	maxNs  atomic.Uint64
}

const (
	numBuckets = 200
	growth     = 1.1
	minNs      = 1000.0
)

var logGrowth = math.Log(growth)

func bucketFor(ns int64) int {
	if ns <= int64(minNs) {
		return 0
	}
	b := int(math.Log(float64(ns)/minNs)/logGrowth) + 1
	if b >= numBuckets {
		b = numBuckets - 1
	}
	return b
}

func bucketUpper(b int) float64 { return minNs * math.Pow(growth, float64(b)) }

// Observe records one duration.
func (h *Histogram) Observe(d time.Duration) {
	ns := int64(d)
	if ns < 0 {
		ns = 0
	}
	h.counts[bucketFor(ns)].Add(1)
	h.total.Add(1)
	h.sumNs.Add(uint64(ns))
	for {
		m := h.maxNs.Load()
		if uint64(ns) <= m || h.maxNs.CompareAndSwap(m, uint64(ns)) {
			break
		}
	}
}

// Summary is a histogram snapshot in microseconds.
type Summary struct {
	Count uint64  `json:"count"`
	Mean  float64 `json:"mean_us"`
	P50   float64 `json:"p50_us"`
	P95   float64 `json:"p95_us"`
	P99   float64 `json:"p99_us"`
	P999  float64 `json:"p999_us"`
	Max   float64 `json:"max_us"`
}

// Summary computes percentiles from the current counts.
func (h *Histogram) Summary() Summary {
	var counts [numBuckets]uint64
	var total uint64
	for i := range counts {
		counts[i] = h.counts[i].Load()
		total += counts[i]
	}
	s := Summary{Count: total, Max: float64(h.maxNs.Load()) / 1e3}
	if total == 0 {
		return s
	}
	s.Mean = float64(h.sumNs.Load()) / float64(h.total.Load()) / 1e3
	q := func(p float64) float64 {
		target := uint64(math.Ceil(p * float64(total)))
		var cum uint64
		for i, c := range counts {
			cum += c
			if cum >= target {
				v := bucketUpper(i) / 1e3
				if v > s.Max {
					v = s.Max
				}
				return v
			}
		}
		return s.Max
	}
	s.P50, s.P95, s.P99, s.P999 = q(0.50), q(0.95), q(0.99), q(0.999)
	return s
}

// Merge adds other's counts into h (used to aggregate per-client histograms).
func (h *Histogram) Merge(other *Histogram) {
	for i := range h.counts {
		h.counts[i].Add(other.counts[i].Load())
	}
	h.total.Add(other.total.Load())
	h.sumNs.Add(other.sumNs.Load())
	om := other.maxNs.Load()
	for {
		m := h.maxNs.Load()
		if om <= m || h.maxNs.CompareAndSwap(m, om) {
			break
		}
	}
}

// Meter turns a monotonically increasing counter into a per-second rate,
// smoothed with an EWMA.
type Meter struct {
	mu    sync.Mutex
	last  uint64
	lastT time.Time
	rate  float64
	init  bool
}

// Update feeds the current counter value and returns the smoothed rate.
func (m *Meter) Update(count uint64, now time.Time) float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.init {
		m.last, m.lastT, m.init = count, now, true
		return 0
	}
	dt := now.Sub(m.lastT).Seconds()
	if dt <= 0 {
		return m.rate
	}
	inst := float64(count-m.last) / dt
	if m.rate == 0 {
		m.rate = inst
	} else {
		m.rate = 0.5*m.rate + 0.5*inst
	}
	m.last, m.lastT = count, now
	return m.rate
}

func (m *Meter) Rate() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.rate
}
