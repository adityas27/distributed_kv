package engine

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"
)

func newStore(t testing.TB, cfg Config) *Store {
	s := New(cfg)
	t.Cleanup(s.Close)
	return s
}

func set(s *Store, k, v string, ver uint64) bool {
	return s.Apply(Item{Key: k, Value: []byte(v), Version: ver})
}

func TestGetSetDelete(t *testing.T) {
	s := newStore(t, Config{})
	if _, ok := s.Get("a"); ok {
		t.Fatal("unexpected hit")
	}
	set(s, "a", "1", 1)
	if v, ok := s.Get("a"); !ok || string(v) != "1" {
		t.Fatalf("got %q %v", v, ok)
	}
	set(s, "a", "2", 2)
	if v, _ := s.Get("a"); string(v) != "2" {
		t.Fatalf("overwrite failed: %q", v)
	}
	if !s.Delete("a", 3) {
		t.Fatal("delete reported missing")
	}
	if _, ok := s.Get("a"); ok {
		t.Fatal("deleted key still present")
	}
	if s.Len() != 0 || s.MemoryUsed() != 0 {
		t.Fatalf("accounting: len=%d mem=%d", s.Len(), s.MemoryUsed())
	}
	st := s.Stats()
	if st.Hits != 2 || st.Misses != 2 || st.Sets != 2 || st.Deletes != 1 {
		t.Fatalf("stats %+v", st)
	}
}

func TestVersionsLastWriterWins(t *testing.T) {
	s := newStore(t, Config{})
	set(s, "k", "new", 10)
	if set(s, "k", "old", 5) {
		t.Fatal("older version applied")
	}
	if v, _ := s.Get("k"); string(v) != "new" {
		t.Fatalf("got %q", v)
	}
	if !set(s, "k", "same", 10) {
		t.Fatal("equal version should apply (idempotent replay)")
	}
	// tombstone blocks older writes (no resurrection)
	s.Delete("k", 20)
	if set(s, "k", "stale", 15) {
		t.Fatal("stale write resurrected a deleted key")
	}
	if !set(s, "k", "fresh", 25) {
		t.Fatal("newer write after delete rejected")
	}
	// delete older than the entry is ignored
	if s.Delete("k", 21) {
		t.Fatal("older delete removed newer entry")
	}
	if s.Version("k") != 25 {
		t.Fatalf("version %d", s.Version("k"))
	}
}

func TestTTLLazyAndActive(t *testing.T) {
	s := newStore(t, Config{ExpiryInterval: 10 * time.Millisecond, Shards: 8})
	now := time.Now()
	s.Apply(Item{Key: "short", Value: []byte("x"), Version: 1, ExpireAt: now.Add(30 * time.Millisecond).UnixNano()})
	s.Apply(Item{Key: "long", Value: []byte("x"), Version: 1, ExpireAt: now.Add(time.Hour).UnixNano()})
	s.Apply(Item{Key: "lazy", Value: []byte("x"), Version: 1, ExpireAt: now.Add(30 * time.Millisecond).UnixNano()})
	if _, ok := s.Get("short"); !ok {
		t.Fatal("expired too early")
	}
	time.Sleep(60 * time.Millisecond)
	if _, ok := s.Get("lazy"); ok {
		t.Fatal("lazy expiry failed")
	}
	deadline := time.Now().Add(2 * time.Second)
	for s.Len() != 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if s.Len() != 1 {
		t.Fatalf("active expiry did not remove key, len=%d", s.Len())
	}
	if _, ok := s.Get("long"); !ok {
		t.Fatal("long-lived key lost")
	}
	if s.Stats().Expired < 2 {
		t.Fatalf("expired counter %d", s.Stats().Expired)
	}
	// already-expired writes are not stored
	if s.Apply(Item{Key: "past", Value: []byte("x"), Version: 2, ExpireAt: now.Add(-time.Second).UnixNano()}) {
		t.Fatal("already expired item applied")
	}
}

func TestMaxKeysEviction(t *testing.T) {
	s := newStore(t, Config{MaxKeys: 100, Shards: 4})
	for i := 0; i < 1000; i++ {
		set(s, fmt.Sprint("k", i), "v", uint64(i+1))
	}
	if s.Len() > 100 {
		t.Fatalf("len %d exceeds limit", s.Len())
	}
	if s.Stats().Evictions != 900 {
		t.Fatalf("evictions %d", s.Stats().Evictions)
	}
}

func TestMemoryLimitEviction(t *testing.T) {
	limit := int64(64 << 10)
	s := newStore(t, Config{MaxMemory: limit, Shards: 8})
	val := make([]byte, 1000)
	for i := 0; i < 1000; i++ {
		s.Apply(Item{Key: fmt.Sprint("k", i), Value: val, Version: uint64(i + 1)})
		if s.MemoryUsed() > limit {
			t.Fatalf("memory %d over limit %d after insert %d", s.MemoryUsed(), limit, i)
		}
	}
	// memory accounting must match a full recount
	var recount int64
	s.Range(func(it Item) bool { recount += int64(len(it.Key)+len(it.Value)) + entryOverhead; return true })
	if recount != s.MemoryUsed() {
		t.Fatalf("accounting drift: counted %d tracked %d", recount, s.MemoryUsed())
	}
}

// hitRatio replays a workload of hot keys mixed with one-off scan keys and
// returns the hit ratio, to compare eviction policies.
func hitRatio(t *testing.T, p Policy, protect bool) float64 {
	s := newStore(t, Config{MaxKeys: 1000, Shards: 16, Policy: p, EvictionSamples: 10})
	if protect {
		s.SetProtector(func(k string) bool { return len(k) > 3 && k[:4] == "hot:" })
	}
	r := rand.New(rand.NewPCG(1, 2))
	var ver uint64
	scan := 0
	hits, total := 0, 0
	for i := 0; i < 200_000; i++ {
		var k string
		if r.IntN(100) < 60 {
			k = fmt.Sprint("hot:", r.IntN(500)) // 500 frequently reused keys
		} else {
			k = fmt.Sprint("scan:", scan) // never reused
			scan++
		}
		total++
		if _, ok := s.Get(k); ok {
			hits++
			continue
		}
		ver++
		s.Apply(Item{Key: k, Value: []byte("v"), Version: ver})
	}
	return float64(hits) / float64(total)
}

func TestEvictionPoliciesUnderScanPollution(t *testing.T) {
	lru := hitRatio(t, PolicyLRU, false)
	lfu := hitRatio(t, PolicyLFU, false)
	ad := hitRatio(t, PolicyAdaptive, false)
	adp := hitRatio(t, PolicyAdaptive, true)
	t.Logf("hit ratio: lru=%.3f lfu=%.3f adaptive=%.3f adaptive+hints=%.3f", lru, lfu, ad, adp)
	// Frequency-aware policies must beat pure recency when one-off scans
	// pollute the cache; intelligence hints must not make things worse.
	if lfu <= lru || ad <= lru {
		t.Fatalf("frequency-aware policies should beat LRU under scans")
	}
	if adp < ad {
		t.Fatalf("protect hints reduced hit ratio")
	}
}

func TestConcurrentAccess(t *testing.T) {
	s := newStore(t, Config{MaxKeys: 5000, Policy: PolicyAdaptive})
	var wg sync.WaitGroup
	var ver struct {
		sync.Mutex
		v uint64
	}
	next := func() uint64 { ver.Lock(); defer ver.Unlock(); ver.v++; return ver.v }
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(g), 9))
			for i := 0; i < 20000; i++ {
				k := fmt.Sprint("k", r.IntN(10000))
				switch r.IntN(10) {
				case 0, 1, 2:
					s.Apply(Item{Key: k, Value: []byte("v"), Version: next()})
				case 3:
					s.Delete(k, next())
				case 4:
					s.Peek(k)
				default:
					s.Get(k)
				}
			}
		}(g)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			n := 0
			s.Range(func(Item) bool { n++; return true })
			s.Sample(32, func(string, AccessInfo) {})
		}
	}()
	wg.Wait()
	if s.Len() > 5000 {
		t.Fatalf("len %d over limit", s.Len())
	}
	n := int64(0)
	s.Range(func(Item) bool { n++; return true })
	if n != s.Len() {
		t.Fatalf("key count drift: range=%d len=%d", n, s.Len())
	}
}

func TestRemoveAndTombstoneSweep(t *testing.T) {
	s := newStore(t, Config{TombstoneTTL: 20 * time.Millisecond, ExpiryInterval: 5 * time.Millisecond, Shards: 1})
	set(s, "a", "1", 1)
	s.Remove("a")
	if s.Version("a") != 0 {
		t.Fatal("Remove left state behind")
	}
	s.Delete("b", 5)
	tombs := 0
	s.RangeTombstones(func(string, uint64) { tombs++ })
	if tombs != 1 {
		t.Fatalf("tombstones %d", tombs)
	}
	time.Sleep(80 * time.Millisecond)
	tombs = 0
	s.RangeTombstones(func(string, uint64) { tombs++ })
	if tombs != 0 {
		t.Fatal("tombstone not swept")
	}
}

func BenchmarkGetParallel(b *testing.B) {
	s := newStore(b, Config{})
	for i := 0; i < 100000; i++ {
		set(s, fmt.Sprint("k", i), "value", uint64(i+1))
	}
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			s.Get(fmt.Sprint("k", i%100000))
			i++
		}
	})
}

func BenchmarkSetParallel(b *testing.B) {
	s := newStore(b, Config{})
	var v struct {
		sync.Mutex
		n uint64
	}
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			v.Lock()
			v.n++
			ver := v.n
			v.Unlock()
			s.Apply(Item{Key: fmt.Sprint("k", i%100000), Value: []byte("value"), Version: ver})
			i++
		}
	})
}
