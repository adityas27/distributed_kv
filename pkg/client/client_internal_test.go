package client

import (
	"sync"
	"testing"
	"time"

	"github.com/adityas27/distributed_kv/internal/ring"
)

// A stale topology must trigger exactly one background refresh, no matter
// how many requests arrive meanwhile (regression: refresh storm).
func TestStaleTopologyRefreshIsSingleFlight(t *testing.T) {
	cc := &ClusterClient{seeds: []string{"127.0.0.1:1"}, clients: map[string]*Client{},
		ring: ring.New([]string{"a"}, 8), topo: Topology{ClientAddrs: map[string]string{"a": "127.0.0.1:1"}},
		fetched: time.Now().Add(-time.Hour)}
	cc.refreshing.Store(true) // a refresh is already in flight
	var wg sync.WaitGroup
	for i := 0; i < 1000; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); cc.For("k") }()
	}
	wg.Wait()
	if !cc.refreshing.Load() || cc.refreshes.Load() != 0 {
		t.Fatal("additional refreshes were started while one was in flight")
	}
}
