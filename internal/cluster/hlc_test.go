package cluster

import (
	"sync"
	"testing"
	"time"
)

func TestClockMonotonic(t *testing.T) {
	var c Clock
	var mu sync.Mutex
	seen := map[uint64]bool{}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			last := uint64(0)
			for i := 0; i < 5000; i++ {
				v := c.Next()
				if v <= last {
					t.Error("not monotonic")
					return
				}
				last = v
				mu.Lock()
				if seen[v] {
					t.Error("duplicate version")
				}
				seen[v] = true
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
}

// After observing a version from a node whose clock is far ahead, new
// versions must still be larger (failover with clock skew).
func TestClockObserveSkew(t *testing.T) {
	var c Clock
	future := uint64(time.Now().Add(time.Hour).UnixNano())
	c.Observe(future)
	if v := c.Next(); v <= future {
		t.Fatalf("next %d not after observed %d", v, future)
	}
	c.Observe(5) // observing the past changes nothing
	if c.Last() < future {
		t.Fatal("clock moved backwards")
	}
}
