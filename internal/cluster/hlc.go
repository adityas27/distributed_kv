package cluster

import (
	"sync/atomic"
	"time"
)

// Clock is a hybrid logical clock producing entry versions.
//
// Versions start from wall-clock nanoseconds (so they are roughly ordered by
// time across nodes) but every version a node has ever observed — through
// replication, migration or WAL replay — pushes the clock forward. A node
// that becomes primary after a failover therefore always issues versions
// newer than anything it holds, even if its wall clock is behind the old
// primary's.
type Clock struct{ last atomic.Uint64 }

// Next returns a fresh version greater than any previously issued or observed.
func (c *Clock) Next() uint64 {
	for {
		old := c.last.Load()
		now := uint64(time.Now().UnixNano())
		if now <= old {
			now = old + 1
		}
		if c.last.CompareAndSwap(old, now) {
			return now
		}
	}
}

// Observe advances the clock to at least v.
func (c *Clock) Observe(v uint64) {
	for {
		old := c.last.Load()
		if v <= old || c.last.CompareAndSwap(old, v) {
			return
		}
	}
}

func (c *Clock) Last() uint64 { return c.last.Load() }
