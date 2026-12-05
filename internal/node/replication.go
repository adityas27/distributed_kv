package node

import (
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adityas27/distributed_kv/internal/cluster"
	"github.com/adityas27/distributed_kv/internal/engine"
)

// replOp is one mutation to ship to a peer.
type replOp struct {
	del      bool
	key      string
	val      []byte
	expireAt int64 // absolute local unix nanos; converted to a relative TTL on the wire
	version  uint64
	done     chan error // nil for fire-and-forget
}

// encodeApply appends the CP.APPLY wire form of op to args. TTLs travel as
// remaining milliseconds so that clock skew between PCs does not shift them.
func encodeApply(args [][]byte, op replOp, now int64) [][]byte {
	if op.del {
		return append(args, []byte("D"), []byte(op.key), nil, []byte(strconv.FormatUint(op.version, 10)), []byte("0"))
	}
	ttl := int64(0)
	if op.expireAt != 0 {
		ttl = (op.expireAt - now) / int64(time.Millisecond)
		if ttl <= 0 {
			ttl = 1
		}
	}
	return append(args, []byte("S"), []byte(op.key), op.val, []byte(strconv.FormatUint(op.version, 10)), []byte(strconv.FormatInt(ttl, 10)))
}

// peerStream batches operations for one peer. A few worker goroutines each
// take whatever is queued (up to maxBatch) and send it as one CP.APPLY call,
// so under load many writes share one round trip.
type peerStream struct {
	id string
	ch chan replOp
}

// Replicator ships writes to replicas and remembers failed deliveries as
// "hints" that are retried once the peer is reachable again.
type Replicator struct {
	n        *Node
	mu       sync.Mutex
	streams  map[string]*peerStream
	hintsMu  sync.Mutex
	hints    map[string]map[string]struct{} // peer -> keys to resend
	resync   map[string]bool                // peer -> hints overflowed: full resync
	maxBatch int
	workers  int
	stop     chan struct{}
	wg       sync.WaitGroup

	sent, failed, dropped, batches, hinted, repaired atomic.Uint64
}

const maxHintsPerPeer = 200_000

func newReplicator(n *Node) *Replicator {
	return &Replicator{n: n, streams: map[string]*peerStream{}, hints: map[string]map[string]struct{}{},
		resync: map[string]bool{}, maxBatch: 512, workers: 4, stop: make(chan struct{})}
}

func (r *Replicator) start() {
	r.wg.Add(1)
	go r.hintLoop()
}

func (r *Replicator) close() {
	close(r.stop)
	r.wg.Wait()
}

func (r *Replicator) stream(peer string) *peerStream {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.streams[peer]
	if !ok {
		s = &peerStream{id: peer, ch: make(chan replOp, 16384)}
		r.streams[peer] = s
		for i := 0; i < r.workers; i++ {
			r.wg.Add(1)
			go r.worker(s)
		}
	}
	return s
}

// send queues op for peer. Fire-and-forget ops are dropped (and hinted) if
// the queue is full; synchronous ops wait for queue space.
func (r *Replicator) send(peer string, op replOp) {
	s := r.stream(peer)
	if op.done == nil {
		select {
		case s.ch <- op:
		default:
			r.dropped.Add(1)
			r.addHint(peer, op.key)
		}
		return
	}
	select {
	case s.ch <- op:
	case <-r.stop:
		op.done <- errors.New("shutting down")
	}
}

func (r *Replicator) worker(s *peerStream) {
	defer r.wg.Done()
	batch := make([]replOp, 0, r.maxBatch)
	for {
		select {
		case <-r.stop:
			return
		case op := <-s.ch:
			batch = append(batch[:0], op)
		}
	fill:
		for len(batch) < r.maxBatch {
			select {
			case op := <-s.ch:
				batch = append(batch, op)
			default:
				break fill
			}
		}
		err := r.deliver(s.id, batch)
		for _, op := range batch {
			if err != nil {
				r.addHint(s.id, op.key)
			}
			if op.done != nil {
				op.done <- err
			}
		}
	}
}

func (r *Replicator) deliver(peer string, batch []replOp) error {
	m, ok := r.n.members.Member(peer)
	if !ok || m.State == cluster.StateDead || m.State == cluster.StateLeft {
		r.failed.Add(uint64(len(batch)))
		return cluster.ErrPeerUnavailable
	}
	now := time.Now().UnixNano()
	args := make([][]byte, 0, 1+5*len(batch))
	args = append(args, []byte("CP.APPLY"))
	for _, op := range batch {
		args = encodeApply(args, op, now)
	}
	v, err := r.n.pool.Call(m.ClusterAddr, args...)
	if err == nil && v.IsError() {
		err = errors.New(string(v.Str))
	}
	r.batches.Add(1)
	if err != nil {
		r.failed.Add(uint64(len(batch)))
		return err
	}
	r.sent.Add(uint64(len(batch)))
	return nil
}

func (r *Replicator) addHint(peer, key string) {
	r.hintsMu.Lock()
	defer r.hintsMu.Unlock()
	if r.resync[peer] {
		return
	}
	h := r.hints[peer]
	if h == nil {
		h = map[string]struct{}{}
		r.hints[peer] = h
	}
	if len(h) >= maxHintsPerPeer {
		r.resync[peer] = true
		delete(r.hints, peer)
		return
	}
	if _, ok := h[key]; !ok {
		h[key] = struct{}{}
		r.hinted.Add(1)
	}
}

// pendingHints returns the number of keys awaiting redelivery.
func (r *Replicator) pendingHints() int {
	r.hintsMu.Lock()
	defer r.hintsMu.Unlock()
	n := 0
	for _, h := range r.hints {
		n += len(h)
	}
	for range r.resync {
		n++
	}
	return n
}

// hintLoop redelivers the *current* state of hinted keys to peers that are
// reachable again (hinted handoff). Because delivery is last-writer-wins by
// version, resending the latest state is always safe.
func (r *Replicator) hintLoop() {
	defer r.wg.Done()
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-r.stop:
			return
		case <-t.C:
		}
		r.hintsMu.Lock()
		work := map[string][]string{}
		full := map[string]bool{}
		for peer, h := range r.hints {
			m, ok := r.n.members.Member(peer)
			if !ok || m.State != cluster.StateAlive {
				continue
			}
			for k := range h {
				work[peer] = append(work[peer], k)
			}
			delete(r.hints, peer)
		}
		for peer := range r.resync {
			if m, ok := r.n.members.Member(peer); ok && m.State == cluster.StateAlive {
				full[peer] = true
				delete(r.resync, peer)
			}
		}
		r.hintsMu.Unlock()
		for peer, keys := range work {
			r.redeliver(peer, keys)
		}
		for peer := range full {
			r.n.rebal.fullSync(peer)
		}
	}
}

func (r *Replicator) redeliver(peer string, keys []string) {
	var batch []replOp
	flush := func() {
		if len(batch) == 0 {
			return
		}
		if err := r.deliver(peer, batch); err != nil {
			for _, op := range batch {
				r.addHint(peer, op.key)
			}
		} else {
			r.repaired.Add(uint64(len(batch)))
		}
		batch = batch[:0]
	}
	for _, k := range keys {
		if op, ok := r.n.currentOp(k); ok {
			batch = append(batch, op)
		}
		if len(batch) >= r.maxBatch {
			flush()
		}
	}
	flush()
}

// currentOp builds a replOp describing key's current local state: the live
// entry, or a delete at the tombstone's version.
func (n *Node) currentOp(key string) (replOp, bool) {
	if it, ok := n.store.Peek(key); ok {
		return replOp{key: key, val: it.Value, expireAt: it.ExpireAt, version: it.Version}, true
	}
	if v := n.store.Version(key); v != 0 {
		return replOp{del: true, key: key, version: v}, true
	}
	return replOp{}, false
}

// replicate ships a local write to the key's other owners (and to every
// active node for hot keys). In sync mode it waits for acknowledgements up to
// the request timeout; failures become hints and do not fail the write.
func (n *Node) replicate(op replOp) {
	r := n.ring()
	var buf [8]string
	targets := r.AppendOwners(buf[:0], op.key, n.cfg.Cluster.ReplicationFactor)
	if n.intel.ReplicateToAll(op.key) {
		targets = r.Nodes()
	}
	self := n.id
	sync := n.cfg.Cluster.ReplicationMode == "sync"
	var waits []chan error
	for _, t := range targets {
		if t == self {
			continue
		}
		o := op
		if sync {
			o.done = make(chan error, 1)
			waits = append(waits, o.done)
		}
		n.repl.send(t, o)
	}
	if len(waits) == 0 {
		return
	}
	timer := time.NewTimer(n.cfg.Cluster.RequestTimeout.D())
	defer timer.Stop()
	for _, w := range waits {
		select {
		case <-w:
		case <-timer.C:
			n.metrics.replTimeouts.Add(1)
			return
		}
	}
}

// applyRemote applies a replicated / migrated mutation from a peer.
func (n *Node) applyRemote(del bool, key string, val []byte, version uint64, ttlMs int64) (bool, error) {
	n.clock.Observe(version)
	if del {
		n.store.Delete(key, version)
		return true, n.logDelete(key, version)
	}
	var exp int64
	if ttlMs > 0 {
		exp = time.Now().Add(time.Duration(ttlMs) * time.Millisecond).UnixNano()
	}
	it := engine.Item{Key: key, Value: val, ExpireAt: exp, Version: version}
	if !n.store.Apply(it) {
		return false, nil
	}
	return true, n.logSet(it)
}
