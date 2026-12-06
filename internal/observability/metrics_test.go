package observability

import (
	"math"
	"sync"
	"testing"
	"time"
)

func TestHistogramPercentiles(t *testing.T) {
	var h Histogram
	for i := 1; i <= 10000; i++ {
		h.Observe(time.Duration(i) * time.Microsecond) // uniform 1µs..10ms
	}
	s := h.Summary()
	check := func(name string, got, want float64) {
		if math.Abs(got-want)/want > 0.1 {
			t.Errorf("%s = %.0f, want ~%.0f", name, got, want)
		}
	}
	check("p50", s.P50, 5000)
	check("p95", s.P95, 9500)
	check("p99", s.P99, 9900)
	check("mean", s.Mean, 5000)
	if s.Count != 10000 || s.Max != 10000 {
		t.Fatalf("count %d max %.0f", s.Count, s.Max)
	}
}

func TestHistogramConcurrentAndMerge(t *testing.T) {
	var a, b Histogram
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				a.Observe(100 * time.Microsecond)
			}
		}()
	}
	wg.Wait()
	b.Observe(time.Second)
	b.Merge(&a)
	if s := b.Summary(); s.Count != 8001 || s.Max != 1e6 {
		t.Fatalf("merged summary %+v", s)
	}
}

func TestMeter(t *testing.T) {
	var m Meter
	now := time.Now()
	m.Update(0, now)
	r := m.Update(1000, now.Add(time.Second))
	if r != 1000 {
		t.Fatalf("rate %f", r)
	}
}
