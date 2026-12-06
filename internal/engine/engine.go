// Package engine is CachePilot's local in-memory storage engine.
//
// Design:
//   - The keyspace is split into N shards (FNV-1a), each guarded by its own
//     RWMutex, so unrelated keys never contend.
//   - GET takes only a shard *read* lock. Recency/frequency metadata used by
//     eviction is updated with atomics, so concurrent readers never serialise.
//   - Eviction is sampled (as in Redis): when over the memory/key budget,
//     a handful of random entries are sampled and the worst one is evicted.
//     This avoids a global LRU list whose maintenance needs a write lock on
//     every read.
//   - Every entry carries a version. Apply() is last-writer-wins on version,
//     which makes replication, migration and WAL replay idempotent and
//     order-insensitive. Deletes leave short-lived tombstones so a delayed,
//     older write cannot resurrect a deleted key.
package engine

import (
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

// Policy selects the eviction strategy.
type Policy int

const (
	PolicyLRU Policy = iota
	PolicyLFU
	// PolicyAdaptive scores entries with LRFU (exponentially-decayed access
	// frequency, a blend of recency and frequency) and additionally honours
	// "protect" hints supplied by the intelligence layer.
	PolicyAdaptive
)

func ParsePolicy(s string) (Policy, bool) {
	switch s {
	case "lru", "LRU", "":
		return PolicyLRU, true
	case "lfu", "LFU":
		return PolicyLFU, true
	case "adaptive", "ADAPTIVE", "lrfu":
		return PolicyAdaptive, true
	}
	return 0, false
}

func (p Policy) String() string {
	switch p {
	case PolicyLFU:
		return "lfu"
	case PolicyAdaptive:
		return "adaptive"
	}
	return "lru"
}

// entryOverhead approximates per-entry bookkeeping memory (map slot, struct,
// slice headers) so the memory budget reflects real usage, not just payload.
const entryOverhead = 112

// Config configures a Store.
type Config struct {
	Shards          int
	MaxMemory       int64 // bytes; 0 = unlimited
	MaxKeys         int64 // 0 = unlimited
	Policy          Policy
	EvictionSamples int
	ExpiryInterval  time.Duration
	TombstoneTTL    time.Duration
	// LRFUHalfLife controls how fast access history decays for PolicyAdaptive.
	LRFUHalfLife time.Duration
}

func (c *Config) defaults() {
	if c.Shards <= 0 {
		c.Shards = 64
	}
	// round up to a power of two for cheap masking
	n := 1
	for n < c.Shards {
		n <<= 1
	}
	c.Shards = n
	if c.EvictionSamples <= 0 {
		c.EvictionSamples = 8
	}
	if c.ExpiryInterval <= 0 {
		c.ExpiryInterval = 100 * time.Millisecond
	}
	if c.TombstoneTTL <= 0 {
		c.TombstoneTTL = 2 * time.Minute
	}
	if c.LRFUHalfLife <= 0 {
		c.LRFUHalfLife = 30 * time.Second
	}
}

// Item is an immutable view of an entry, used for snapshots, replication and
// migration. ExpireAt is absolute local time in unix nanoseconds (0 = none).
type Item struct {
	Key      string
	Value    []byte
	ExpireAt int64
	Version  uint64
}

type entry struct {
	value    []byte
	expireAt int64
	version  uint64
	size     int64

	lastAccess atomic.Int64  // unix nanos
	freq       atomic.Uint32 // LFU logarithmic counter
	crf        atomic.Uint64 // LRFU combined-recency-frequency (float64 bits)
}

type tombstone struct {
	version  uint64
	expireAt int64
}

type shard struct {
	mu    sync.RWMutex
	items map[string]*entry
	tombs map[string]tombstone
}

// Stats is a point-in-time copy of engine counters.
type Stats struct {
	Keys       int64   `json:"keys"`
	MemoryUsed int64   `json:"memory_used"`
	MemoryMax  int64   `json:"memory_max"`
	Hits       uint64  `json:"hits"`
	Misses     uint64  `json:"misses"`
	HitRatio   float64 `json:"hit_ratio"`
	Sets       uint64  `json:"sets"`
	Deletes    uint64  `json:"deletes"`
	Evictions  uint64  `json:"evictions"`
	Expired    uint64  `json:"expired"`
	Rejected   uint64  `json:"rejected_stale"`
	Policy     string  `json:"eviction_policy"`
}

// Store is a concurrent, sharded, versioned key-value store.
type Store struct {
	cfg    Config
	shards []*shard
	mask   uint32

	mem  atomic.Int64
	keys atomic.Int64

	hits, misses, sets, deletes, evictions, expired, rejected atomic.Uint64

	protect atomic.Pointer[func(string) bool]

	stop chan struct{}
	done chan struct{}
	once sync.Once
}

// New creates a store and starts its background expiry worker.
func New(cfg Config) *Store {
	cfg.defaults()
	s := &Store{
		cfg:    cfg,
		shards: make([]*shard, cfg.Shards),
		mask:   uint32(cfg.Shards - 1),
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
	}
	for i := range s.shards {
		s.shards[i] = &shard{items: make(map[string]*entry), tombs: make(map[string]tombstone)}
	}
	go s.expiryLoop()
	return s
}

// Close stops background work. The store remains readable.
func (s *Store) Close() {
	s.once.Do(func() {
		close(s.stop)
		<-s.done
	})
}

func (s *Store) Config() Config { return s.cfg }

func (s *Store) shardFor(key string) *shard {
	// inline FNV-1a to avoid allocations on the hot path
	var h uint32 = 2166136261
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return s.shards[h&s.mask]
}

// SetProtector installs a predicate (supplied by the intelligence layer)
// naming keys predicted to be hot. PolicyAdaptive avoids evicting them.
// Pass nil to clear.
func (s *Store) SetProtector(fn func(key string) bool) {
	if fn == nil {
		s.protect.Store(nil)
		return
	}
	s.protect.Store(&fn)
}

// Get returns the value for key and records the access.
// The returned slice must not be modified.
func (s *Store) Get(key string) ([]byte, bool) {
	sh := s.shardFor(key)
	now := time.Now().UnixNano()
	sh.mu.RLock()
	e, ok := sh.items[key]
	if !ok {
		sh.mu.RUnlock()
		s.misses.Add(1)
		return nil, false
	}
	if e.expireAt != 0 && e.expireAt <= now {
		sh.mu.RUnlock()
		s.expireKey(sh, key, now)
		s.misses.Add(1)
		return nil, false
	}
	s.touch(e, now)
	v := e.value
	sh.mu.RUnlock()
	s.hits.Add(1)
	return v, true
}

// Peek returns the item without recording an access or touching stats.
func (s *Store) Peek(key string) (Item, bool) {
	sh := s.shardFor(key)
	now := time.Now().UnixNano()
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	e, ok := sh.items[key]
	if !ok || (e.expireAt != 0 && e.expireAt <= now) {
		return Item{}, false
	}
	return Item{Key: key, Value: e.value, ExpireAt: e.expireAt, Version: e.version}, true
}

// Version returns the current version of key (entry or tombstone), 0 if unknown.
func (s *Store) Version(key string) uint64 {
	sh := s.shardFor(key)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	if e, ok := sh.items[key]; ok {
		return e.version
	}
	if t, ok := sh.tombs[key]; ok {
		return t.version
	}
	return 0
}

func (s *Store) touch(e *entry, now int64) {
	switch s.cfg.Policy {
	case PolicyLRU:
		e.lastAccess.Store(now)
	case PolicyLFU:
		lfuIncr(e)
		e.lastAccess.Store(now)
	case PolicyAdaptive:
		prev := e.lastAccess.Swap(now)
		old := math.Float64frombits(e.crf.Load())
		decayed := old * math.Exp2(-float64(now-prev)/float64(s.cfg.LRFUHalfLife))
		e.crf.Store(math.Float64bits(decayed + 1))
	}
}

// lfuIncr implements Redis' probabilistic logarithmic counter: the counter
// saturates at 255 and grows ~logarithmically with the access count.
func lfuIncr(e *entry) {
	for {
		c := e.freq.Load()
		if c >= 255 {
			return
		}
		base := float64(0)
		if c > 5 {
			base = float64(c - 5)
		}
		if rand.Float64() >= 1.0/(base*10+1) {
			return
		}
		if e.freq.CompareAndSwap(c, c+1) {
			return
		}
	}
}

// Apply stores item if its version is not older than what the store has
// seen for the key (entry or tombstone). It reports whether it was applied.
// The store takes ownership of item.Value.
func (s *Store) Apply(it Item) bool {
	now := time.Now().UnixNano()
	if it.ExpireAt != 0 && it.ExpireAt <= now {
		// Already expired: behave like a delete at that version.
		s.Delete(it.Key, it.Version)
		return false
	}
	sh := s.shardFor(it.Key)
	sh.mu.Lock()
	if t, ok := sh.tombs[it.Key]; ok {
		if t.version > it.Version {
			sh.mu.Unlock()
			s.rejected.Add(1)
			return false
		}
		delete(sh.tombs, it.Key)
	}
	size := int64(len(it.Key)+len(it.Value)) + entryOverhead
	if old, ok := sh.items[it.Key]; ok {
		if old.version > it.Version {
			sh.mu.Unlock()
			s.rejected.Add(1)
			return false
		}
		s.mem.Add(size - old.size)
	} else {
		s.mem.Add(size)
		s.keys.Add(1)
	}
	e := &entry{value: it.Value, expireAt: it.ExpireAt, version: it.Version, size: size}
	e.lastAccess.Store(now)
	e.freq.Store(5) // Redis' LFU_INIT_VAL: new keys get a grace period
	e.crf.Store(math.Float64bits(1))
	sh.items[it.Key] = e
	s.sets.Add(1)
	if s.overBudget() {
		s.evictLocked(sh, it.Key, now)
	}
	sh.mu.Unlock()
	if s.overBudget() {
		s.evictGlobal(now)
	}
	return true
}

// Delete removes key if version is not older than the stored version, and
// leaves a tombstone. It reports whether a live entry was removed.
func (s *Store) Delete(key string, version uint64) bool {
	sh := s.shardFor(key)
	now := time.Now().UnixNano()
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if t, ok := sh.tombs[key]; ok && t.version > version {
		return false
	}
	existed := false
	if e, ok := sh.items[key]; ok {
		if e.version > version {
			s.rejected.Add(1)
			return false
		}
		existed = e.expireAt == 0 || e.expireAt > now
		s.removeLocked(sh, key, e)
	}
	sh.tombs[key] = tombstone{version: version, expireAt: now + int64(s.cfg.TombstoneTTL)}
	s.deletes.Add(1)
	return existed
}

// Remove drops a key locally without leaving a tombstone (used when a node
// hands a key off to its new owner during rebalancing).
func (s *Store) Remove(key string) {
	sh := s.shardFor(key)
	sh.mu.Lock()
	if e, ok := sh.items[key]; ok {
		s.removeLocked(sh, key, e)
	}
	sh.mu.Unlock()
}

func (s *Store) removeLocked(sh *shard, key string, e *entry) {
	delete(sh.items, key)
	s.mem.Add(-e.size)
	s.keys.Add(-1)
}

func (s *Store) expireKey(sh *shard, key string, now int64) {
	sh.mu.Lock()
	if e, ok := sh.items[key]; ok && e.expireAt != 0 && e.expireAt <= now {
		s.removeLocked(sh, key, e)
		s.expired.Add(1)
	}
	sh.mu.Unlock()
}

func (s *Store) overBudget() bool {
	return (s.cfg.MaxMemory > 0 && s.mem.Load() > s.cfg.MaxMemory) ||
		(s.cfg.MaxKeys > 0 && s.keys.Load() > s.cfg.MaxKeys)
}

// evictLocked evicts sampled victims from sh (whose lock is held) until the
// store is within budget. skip is the key just written, which is never the
// victim of its own insertion.
func (s *Store) evictLocked(sh *shard, skip string, now int64) {
	for s.overBudget() {
		victim := s.pickVictim(sh, skip, now)
		if victim == "" {
			return
		}
		s.removeLocked(sh, victim, sh.items[victim])
		s.evictions.Add(1)
	}
}

// evictGlobal is the fallback when the writing shard had nothing to evict.
func (s *Store) evictGlobal(now int64) {
	start := rand.IntN(len(s.shards))
	for i := 0; i < len(s.shards) && s.overBudget(); i++ {
		sh := s.shards[(start+i)%len(s.shards)]
		sh.mu.Lock()
		s.evictLocked(sh, "", now)
		sh.mu.Unlock()
	}
}

// pickVictim samples entries and returns the one with the lowest score.
// Expired entries are always preferred. Protected (predicted-hot) keys are
// skipped under PolicyAdaptive unless every sample is protected.
func (s *Store) pickVictim(sh *shard, skip string, now int64) string {
	var protect func(string) bool
	if s.cfg.Policy == PolicyAdaptive {
		if p := s.protect.Load(); p != nil {
			protect = *p
		}
	}
	best, bestProtected := "", ""
	bestScore, bestProtScore := math.Inf(1), math.Inf(1)
	n := 0
	for k, e := range sh.items { // Go map iteration starts at a random offset
		if k == skip {
			continue
		}
		if e.expireAt != 0 && e.expireAt <= now {
			return k
		}
		sc := s.score(e, now)
		if protect != nil && protect(k) {
			if sc < bestProtScore {
				bestProtScore, bestProtected = sc, k
			}
		} else if sc < bestScore {
			bestScore, best = sc, k
		}
		n++
		if n >= s.cfg.EvictionSamples {
			break
		}
	}
	if best == "" {
		return bestProtected
	}
	return best
}

// score: lower means "evict first".
func (s *Store) score(e *entry, now int64) float64 {
	last := e.lastAccess.Load()
	switch s.cfg.Policy {
	case PolicyLFU:
		// decay one counter step per minute of idleness (Redis lfu-decay-time=1)
		c := float64(e.freq.Load()) - float64(now-last)/float64(time.Minute)
		return c + float64(last)/1e19 // tie-break by recency
	case PolicyAdaptive:
		crf := math.Float64frombits(e.crf.Load())
		return crf * math.Exp2(-float64(now-last)/float64(s.cfg.LRFUHalfLife))
	default:
		return float64(last)
	}
}

// Range calls fn for every live item. Items are copied out shard by shard,
// so fn may block (e.g. do network I/O) without holding engine locks.
func (s *Store) Range(fn func(Item) bool) {
	now := time.Now().UnixNano()
	var buf []Item
	for _, sh := range s.shards {
		buf = buf[:0]
		sh.mu.RLock()
		for k, e := range sh.items {
			if e.expireAt != 0 && e.expireAt <= now {
				continue
			}
			buf = append(buf, Item{Key: k, Value: e.value, ExpireAt: e.expireAt, Version: e.version})
		}
		sh.mu.RUnlock()
		for _, it := range buf {
			if !fn(it) {
				return
			}
		}
	}
}

// RangeTombstones calls fn for every live tombstone (deleted key + version).
func (s *Store) RangeTombstones(fn func(key string, version uint64)) {
	type kv struct {
		k string
		v uint64
	}
	var buf []kv
	for _, sh := range s.shards {
		buf = buf[:0]
		sh.mu.RLock()
		for k, t := range sh.tombs {
			buf = append(buf, kv{k, t.version})
		}
		sh.mu.RUnlock()
		for _, x := range buf {
			fn(x.k, x.v)
		}
	}
}

// AccessInfo describes how an entry has been used (for intelligence).
type AccessInfo struct {
	LastAccess int64
	ExpireAt   int64
	Version    uint64
}

// Access returns access metadata without counting as an access.
func (s *Store) Access(key string) (AccessInfo, bool) {
	sh := s.shardFor(key)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	e, ok := sh.items[key]
	if !ok {
		return AccessInfo{}, false
	}
	return AccessInfo{LastAccess: e.lastAccess.Load(), ExpireAt: e.expireAt, Version: e.version}, true
}

// Sample calls fn for up to n entries taken from random shards (no access is
// recorded). Used by the intelligence layer for adaptive TTL decisions.
func (s *Store) Sample(n int, fn func(key string, info AccessInfo)) {
	type kv struct {
		k string
		a AccessInfo
	}
	var buf []kv
	per := n/8 + 1
	for tries := 0; tries < 8 && len(buf) < n; tries++ {
		sh := s.shards[rand.IntN(len(s.shards))]
		sh.mu.RLock()
		c := 0
		for k, e := range sh.items {
			buf = append(buf, kv{k, AccessInfo{LastAccess: e.lastAccess.Load(), ExpireAt: e.expireAt, Version: e.version}})
			c++
			if c >= per {
				break
			}
		}
		sh.mu.RUnlock()
	}
	for _, x := range buf {
		fn(x.k, x.a)
	}
}

func (s *Store) Len() int64 { return s.keys.Load() }

func (s *Store) MemoryUsed() int64 { return s.mem.Load() }

func (s *Store) Stats() Stats {
	h, m := s.hits.Load(), s.misses.Load()
	ratio := 0.0
	if h+m > 0 {
		ratio = float64(h) / float64(h+m)
	}
	return Stats{
		Keys: s.keys.Load(), MemoryUsed: s.mem.Load(), MemoryMax: s.cfg.MaxMemory,
		Hits: h, Misses: m, HitRatio: ratio, Sets: s.sets.Load(), Deletes: s.deletes.Load(),
		Evictions: s.evictions.Load(), Expired: s.expired.Load(), Rejected: s.rejected.Load(),
		Policy: s.cfg.Policy.String(),
	}
}

// Flush removes every entry (no tombstones). Used by tests and FLUSHALL.
func (s *Store) Flush() {
	for _, sh := range s.shards {
		sh.mu.Lock()
		for k, e := range sh.items {
			s.removeLocked(sh, k, e)
		}
		sh.tombs = make(map[string]tombstone)
		sh.mu.Unlock()
	}
}

// expiryLoop actively removes expired entries and stale tombstones. Each tick
// scans a slice of the shards so that work is spread out over time.
func (s *Store) expiryLoop() {
	defer close(s.done)
	t := time.NewTicker(s.cfg.ExpiryInterval)
	defer t.Stop()
	perTick := len(s.shards) / 8
	if perTick < 1 {
		perTick = 1
	}
	next := 0
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
		}
		now := time.Now().UnixNano()
		for i := 0; i < perTick; i++ {
			s.sweepShard(s.shards[next], now)
			next = (next + 1) % len(s.shards)
		}
	}
}

func (s *Store) sweepShard(sh *shard, now int64) {
	sh.mu.Lock()
	for k, e := range sh.items {
		if e.expireAt != 0 && e.expireAt <= now {
			s.removeLocked(sh, k, e)
			s.expired.Add(1)
		}
	}
	for k, t := range sh.tombs {
		if t.expireAt <= now {
			delete(sh.tombs, k)
		}
	}
	sh.mu.Unlock()
}

// SweepNow synchronously sweeps every shard (tests, shutdown).
func (s *Store) SweepNow() {
	now := time.Now().UnixNano()
	for _, sh := range s.shards {
		s.sweepShard(sh, now)
	}
}
