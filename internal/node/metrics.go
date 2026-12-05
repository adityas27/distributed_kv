package node

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/adityas27/distributed_kv/internal/observability"
)

type nodeMetrics struct {
	gets, sets, dels     atomic.Uint64
	forwarded, fwdErrors atomic.Uint64
	served               atomic.Uint64 // CP.FWD requests served for peers
	hotLocal             atomic.Uint64 // hot-key reads served locally instead of forwarded
	replApplied          atomic.Uint64
	replTimeouts         atomic.Uint64
	walErrors            atomic.Uint64
	originFetches        atomic.Uint64
	originErrors         atomic.Uint64
	prefetchLoaded       atomic.Uint64
	prefetchHits         atomic.Uint64
	refreshed            atomic.Uint64

	getLat, setLat, delLat, fwdLat observability.Histogram

	getRate, setRate, fwdRate observability.Meter

	// keys loaded by prefetch and not yet read (to measure prewarm accuracy)
	prefetched sync.Map
}

func newNodeMetrics() *nodeMetrics { return &nodeMetrics{} }

func (m *nodeMetrics) noteHit(key string) {
	if _, ok := m.prefetched.LoadAndDelete(key); ok {
		m.prefetchHits.Add(1)
	}
}

func (m *nodeMetrics) notePrefetched(key string) {
	m.prefetched.Store(key, time.Now())
	m.prefetchLoaded.Add(1)
}

// pruneprefetched drops stale prefetch markers so the map stays bounded.
func (m *nodeMetrics) prunePrefetched(maxAge time.Duration) {
	cut := time.Now().Add(-maxAge)
	m.prefetched.Range(func(k, v any) bool {
		if v.(time.Time).Before(cut) {
			m.prefetched.Delete(k)
		}
		return true
	})
}
