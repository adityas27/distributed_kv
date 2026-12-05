package node

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adityas27/distributed_kv/internal/engine"
	"github.com/adityas27/distributed_kv/internal/ring"
)

// rebalancer moves data when the ring changes (node join, leave, failure,
// recovery, activation). For every local key it compares the owners in the
// previous ring P with those in the new ring N:
//
//   - self not in N: hand the key off to every node in N, then drop it
//     (unless it is a hot key this node keeps as an extra replica).
//   - self is N's primary: push to owners in N that were not owners in P
//     (a new replica, e.g. after a failure or a join).
//   - self was P's primary but is not N's primary: push to N's primary (this
//     brings a recovered or newly joined primary up to date, including
//     deletes, which are shipped as versioned tombstones).
//
// All transfers are last-writer-wins by version, so duplicated or reordered
// transfers are harmless. Keys are migrated most-recently-used first, which
// prewarms new owners with the data most likely to be requested next.
type rebalancer struct {
	n       *Node
	mu      sync.Mutex
	prev    *ring.Ring
	trigger chan struct{}
	stop    chan struct{}
	done    chan struct{}
	running sync.Mutex

	runs, moved, pushed, failed atomic.Uint64
	lastRun                     atomic.Value // RebalanceRun
}

// RebalanceRun summarises one rebalance pass.
type RebalanceRun struct {
	At        time.Time `json:"at"`
	Ring      []string  `json:"ring"`
	Scanned   int       `json:"scanned"`
	Pushed    int       `json:"pushed"`
	HandedOff int       `json:"handed_off"`
	Failed    int       `json:"failed"`
	Duration  string    `json:"duration"`
}

func newRebalancer(n *Node) *rebalancer {
	return &rebalancer{n: n, trigger: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{})}
}

func (r *rebalancer) start() {
	r.mu.Lock()
	r.prev = r.n.ring()
	r.mu.Unlock()
	go r.loop()
}

func (r *rebalancer) close() {
	select {
	case <-r.stop:
		return
	default:
	}
	close(r.stop)
	<-r.done
}

func (r *rebalancer) onRingChange(*ring.Ring) {
	select {
	case r.trigger <- struct{}{}:
	default:
	}
}

func (r *rebalancer) loop() {
	defer close(r.done)
	sweep := time.NewTicker(30 * time.Second)
	defer sweep.Stop()
	for {
		select {
		case <-r.stop:
			return
		case <-r.trigger:
			// debounce bursts of membership changes
			t := time.NewTimer(300 * time.Millisecond)
		wait:
			for {
				select {
				case <-r.trigger:
					t.Reset(300 * time.Millisecond)
				case <-t.C:
					break wait
				case <-r.stop:
					t.Stop()
					return
				}
			}
			r.run(false)
		case <-sweep.C:
			r.run(true) // anti-entropy: hand off stray keys only
			r.n.housekeeping()
		}
	}
}

// runNow runs a pass synchronously (graceful leave).
func (r *rebalancer) runNow() { r.run(false) }

type migration struct {
	item    engine.Item
	del     bool
	targets []string
	handoff bool
	access  int64
}

func (r *rebalancer) run(sweepOnly bool) {
	r.running.Lock()
	defer r.running.Unlock()
	n := r.n
	start := time.Now()
	next := n.ring()
	r.mu.Lock()
	prev := r.prev
	if !sweepOnly {
		r.prev = next
	}
	r.mu.Unlock()
	if sweepOnly {
		prev = next
	}
	if prev == nil {
		prev = next
	}
	rf := n.cfg.Cluster.ReplicationFactor
	self := n.id

	var work []migration
	plan := func(key string, it engine.Item, del bool) {
		newOwners := next.Owners(key, rf)
		if len(newOwners) == 0 {
			return
		}
		if !contains(newOwners, self) {
			if !del && n.intel.ServeLocally(key) {
				return
			}
			work = append(work, migration{item: it, del: del, targets: newOwners, handoff: true})
			return
		}
		if sweepOnly {
			return
		}
		oldOwners := prev.Owners(key, rf)
		var targets []string
		if newOwners[0] == self {
			for _, o := range newOwners[1:] {
				if !contains(oldOwners, o) {
					targets = append(targets, o)
				}
			}
		} else if len(oldOwners) > 0 && oldOwners[0] == self {
			targets = append(targets, newOwners[0])
		}
		if len(targets) > 0 {
			work = append(work, migration{item: it, del: del, targets: targets})
		}
	}
	scanned := 0
	n.store.Range(func(it engine.Item) bool {
		scanned++
		plan(it.Key, it, false)
		return true
	})
	if !sweepOnly {
		n.store.RangeTombstones(func(key string, version uint64) {
			plan(key, engine.Item{Key: key, Version: version}, true)
		})
	}
	if len(work) == 0 {
		if !sweepOnly {
			r.record(start, next, scanned, 0, 0, 0)
		}
		return
	}
	// most recently used first: new owners get their hottest data first
	for i := range work {
		if a, ok := n.store.Access(work[i].item.Key); ok {
			work[i].access = a.LastAccess
		}
	}
	sort.SliceStable(work, func(i, j int) bool { return work[i].access > work[j].access })

	batch := n.cfg.Cluster.RebalanceBatch
	if batch <= 0 {
		batch = 256
	}
	perTarget := map[string][]int{}
	for i, m := range work {
		for _, t := range m.targets {
			if t != self {
				perTarget[t] = append(perTarget[t], i)
			}
		}
	}
	okCount := make([]int, len(work))
	pushed, failed := 0, 0
	for target, idxs := range perTarget {
		for s := 0; s < len(idxs); s += batch {
			e := min(s+batch, len(idxs))
			ops := make([]replOp, 0, e-s)
			for _, i := range idxs[s:e] {
				m := work[i]
				ops = append(ops, replOp{del: m.del, key: m.item.Key, val: m.item.Value, expireAt: m.item.ExpireAt, version: m.item.Version})
			}
			if err := n.repl.deliver(target, ops); err != nil {
				failed += len(ops)
				for _, op := range ops {
					n.repl.addHint(target, op.key)
				}
				continue
			}
			pushed += len(ops)
			for _, i := range idxs[s:e] {
				okCount[i]++
			}
		}
	}
	handed := 0
	for i, m := range work {
		if !m.handoff || m.del {
			continue
		}
		need := 0
		for _, t := range m.targets {
			if t != self {
				need++
			}
		}
		// drop our copy only if every new owner received it and it was not
		// overwritten locally in the meantime
		if okCount[i] == need {
			if cur, ok := n.store.Peek(m.item.Key); ok && cur.Version == m.item.Version {
				n.store.Remove(m.item.Key)
				handed++
			}
		}
	}
	r.runs.Add(1)
	r.pushed.Add(uint64(pushed))
	r.moved.Add(uint64(handed))
	r.failed.Add(uint64(failed))
	r.record(start, next, scanned, pushed, handed, failed)
}

func (r *rebalancer) record(start time.Time, next *ring.Ring, scanned, pushed, handed, failed int) {
	run := RebalanceRun{At: start, Ring: next.Nodes(), Scanned: scanned, Pushed: pushed, HandedOff: handed,
		Failed: failed, Duration: time.Since(start).Round(time.Millisecond).String()}
	r.lastRun.Store(run)
	if pushed+handed+failed > 0 {
		r.n.log.Info("rebalance", "ring", run.Ring, "scanned", scanned, "pushed", pushed, "handed_off", handed, "failed", failed, "took", run.Duration)
	}
}

// fullSync pushes every key the peer should own (used when hinted handoff
// overflowed while the peer was unreachable).
func (r *rebalancer) fullSync(peer string) {
	n := r.n
	rf := n.cfg.Cluster.ReplicationFactor
	ring := n.ring()
	var ops []replOp
	flush := func() {
		if len(ops) > 0 {
			_ = n.repl.deliver(peer, ops)
			ops = ops[:0]
		}
	}
	n.store.Range(func(it engine.Item) bool {
		if ring.Primary(it.Key) == n.id && ring.IsOwner(it.Key, peer, rf) {
			ops = append(ops, replOp{key: it.Key, val: it.Value, expireAt: it.ExpireAt, version: it.Version})
			if len(ops) >= 256 {
				flush()
			}
		}
		return true
	})
	flush()
}

func (r *rebalancer) status() map[string]any {
	out := map[string]any{"runs": r.runs.Load(), "keys_pushed": r.pushed.Load(), "keys_handed_off": r.moved.Load(), "failed": r.failed.Load()}
	if v := r.lastRun.Load(); v != nil {
		out["last"] = v
	}
	return out
}

// housekeeping prunes bounded bookkeeping maps.
func (n *Node) housekeeping() {
	n.metrics.prunePrefetched(5 * time.Minute)
	cut := time.Now().Add(-30 * time.Second)
	n.recentPrefetch.Range(func(k, v any) bool {
		if v.(time.Time).Before(cut) {
			n.recentPrefetch.Delete(k)
		}
		return true
	})
}
