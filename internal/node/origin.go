package node

import (
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/adityas27/distributed_kv/internal/config"
)

// origin is an optional backing data source used for read-through on a miss,
// predictive prefetching and refresh-ahead. The URL template's {key} is
// replaced with the escaped key; 200 = value, 404 = not found.
type origin struct {
	tmpl   string
	ttl    time.Duration
	client *http.Client
	m      *nodeMetrics

	mu       sync.Mutex
	inflight map[string]*originCall
	sem      chan struct{}
}

type originCall struct {
	wg  sync.WaitGroup
	val []byte
	ok  bool
}

var errNotFound = errors.New("not found")

func newOrigin(cfg config.OriginConfig, m *nodeMetrics) *origin {
	to := cfg.Timeout.D()
	if to <= 0 {
		to = 500 * time.Millisecond
	}
	return &origin{tmpl: cfg.URL, ttl: cfg.TTL.D(), m: m, inflight: map[string]*originCall{},
		sem:    make(chan struct{}, 64),
		client: &http.Client{Timeout: to, Transport: &http.Transport{MaxIdleConnsPerHost: 64, IdleConnTimeout: 30 * time.Second}}}
}

func (o *origin) fetch(key string) ([]byte, error) {
	u := strings.ReplaceAll(o.tmpl, "{key}", url.PathEscape(key))
	resp, err := o.client.Get(u)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, errNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return nil, errors.New("origin status " + resp.Status)
	}
	return io.ReadAll(io.LimitReader(resp.Body, 64<<20))
}

// load fetches key, collapsing concurrent loads of the same key into one
// origin request (singleflight) to avoid a thundering herd on a hot miss.
func (o *origin) load(key string) ([]byte, bool) {
	o.mu.Lock()
	if c, ok := o.inflight[key]; ok {
		o.mu.Unlock()
		c.wg.Wait()
		return c.val, c.ok
	}
	c := &originCall{}
	c.wg.Add(1)
	o.inflight[key] = c
	o.mu.Unlock()

	o.m.originFetches.Add(1)
	v, err := o.fetch(key)
	if err != nil && !errors.Is(err, errNotFound) {
		o.m.originErrors.Add(1)
	}
	c.val, c.ok = v, err == nil
	o.mu.Lock()
	delete(o.inflight, key)
	o.mu.Unlock()
	c.wg.Done()
	return c.val, c.ok
}

// loadFromOrigin performs read-through as primary: fetch, store, replicate.
func (n *Node) loadFromOrigin(key string) ([]byte, bool) {
	v, ok := n.origin.load(key)
	if !ok {
		return nil, false
	}
	var exp int64
	if n.origin.ttl > 0 {
		exp = time.Now().Add(n.origin.ttl).UnixNano()
	}
	// A WAL failure only means the cached copy is not durable; the value is
	// still correct, so it is served either way (the origin stays the source
	// of truth).
	_, _ = n.write(key, v, exp)
	return v, true
}

// prefetchLocal loads key from the origin if this node is its primary and
// it is not cached yet. Concurrency is bounded; excess prefetches are skipped.
func (n *Node) prefetchLocal(key string) {
	if n.origin == nil || n.stopping.Load() {
		return
	}
	if _, ok := n.store.Peek(key); ok {
		return
	}
	select {
	case n.origin.sem <- struct{}{}:
	default:
		return
	}
	defer func() { <-n.origin.sem }()
	if _, ok := n.loadFromOrigin(key); ok {
		n.metrics.notePrefetched(key)
	}
}

// prefetch routes a prefetch to the key's primary. Repeated remote
// predictions of the same key within a second are suppressed, and the number of
// in-flight prefetches is bounded so prewarming can never flood a node.
func (n *Node) prefetch(key string) {
	if n.origin == nil {
		return
	}
	primary := n.ring().Primary(key)
	if primary == "" {
		return
	}
	if primary == n.id {
		if _, ok := n.store.Peek(key); !ok {
			go n.prefetchLocal(key)
		}
		return
	}
	if _, ok := n.store.Peek(key); ok {
		return // we hold a copy (replica / hot key), so the primary does too
	}
	// Suppress repeated remote prefetch requests for the same key briefly:
	// a popular predecessor would otherwise trigger one per read.
	now := time.Now()
	if t, ok := n.recentPrefetch.Load(key); ok && now.Sub(t.(time.Time)) < time.Second {
		return
	}
	n.recentPrefetch.Store(key, now)
	m, ok := n.members.Member(primary)
	if !ok {
		return
	}
	select {
	case n.origin.sem <- struct{}{}:
	default:
		return
	}
	go func() {
		defer func() { <-n.origin.sem }()
		_, _ = n.pool.Call(m.ClusterAddr, []byte("CP.PREFETCH"), []byte(key))
	}()
}
