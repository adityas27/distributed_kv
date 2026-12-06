// Command cpbench is a load generator and benchmark for CachePilot and Redis.
//
// It speaks RESP, so the same binary and the same code path measure both
// systems. Examples:
//
//	cpbench -addrs 127.0.0.1:7001 -dist zipf -read 0.9 -duration 20s
//	cpbench -addrs 127.0.0.1:6379 -name redis -json results/redis.json
//	cpbench -addrs 10.0.0.1:7001,10.0.0.2:7001,10.0.0.3:7001 -dist hotkey
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adityas27/distributed_kv/internal/observability"
	"github.com/adityas27/distributed_kv/pkg/client"
)

type opts struct {
	name        string
	addrs       []string
	cluster     bool
	clients     int
	duration    time.Duration
	warmup      time.Duration
	keys        int
	valueSize   int
	read        float64
	dist        string
	zipfS       float64
	hotFrac     float64
	hotKeys     int
	shiftEvery  time.Duration
	preload     bool
	cacheAside  bool
	ttl         time.Duration
	rate        float64
	seqLen      int
	jsonOut     string
	pipeline    int
	preloadOnly bool
}

// Result is written as JSON for reproducible comparisons.
type Result struct {
	Name        string                           `json:"name"`
	Started     time.Time                        `json:"started"`
	Options     map[string]any                   `json:"options"`
	Duration    float64                          `json:"duration_s"`
	Ops         uint64                           `json:"ops"`
	Throughput  float64                          `json:"ops_per_sec"`
	Gets        uint64                           `json:"gets"`
	Sets        uint64                           `json:"sets"`
	Errors      uint64                           `json:"errors"`
	HitRatio    float64                          `json:"hit_ratio"`
	Latency     map[string]observability.Summary `json:"latency"`
	Timeline    []Tick                           `json:"timeline"`
	FirstErrors []string                         `json:"first_errors,omitempty"`
}

// Tick is one second of the run.
type Tick struct {
	T        int     `json:"t"`
	Ops      uint64  `json:"ops"`
	HitRatio float64 `json:"hit_ratio"`
	P99us    float64 `json:"p99_us"`
}

func main() {
	var o opts
	var addrs string
	flag.StringVar(&o.name, "name", "run", "label stored in the result")
	flag.StringVar(&addrs, "addrs", "127.0.0.1:7001", "comma-separated server addresses; clients are spread round-robin")
	flag.BoolVar(&o.cluster, "cluster", false, "use the cluster-aware client (route straight to primaries)")
	flag.IntVar(&o.clients, "clients", 50, "concurrent clients (one connection each)")
	flag.DurationVar(&o.duration, "duration", 15*time.Second, "measured duration")
	flag.DurationVar(&o.warmup, "warmup", 2*time.Second, "unmeasured warm-up")
	flag.IntVar(&o.keys, "keys", 100000, "keyspace size")
	flag.IntVar(&o.valueSize, "value", 128, "value size in bytes")
	flag.Float64Var(&o.read, "read", 0.9, "fraction of operations that are GETs")
	flag.StringVar(&o.dist, "dist", "zipf", "key distribution: uniform | zipf | hotkey | shifting | sequence")
	flag.Float64Var(&o.zipfS, "zipf", 1.1, "zipf exponent s (>1)")
	flag.Float64Var(&o.hotFrac, "hot-frac", 0.5, "hotkey: fraction of requests going to the hot keys")
	flag.IntVar(&o.hotKeys, "hot-keys", 3, "hotkey: number of hot keys")
	flag.DurationVar(&o.shiftEvery, "shift-every", 5*time.Second, "shifting: how often the hot set moves")
	flag.BoolVar(&o.preload, "preload", true, "write every key once before the run")
	flag.BoolVar(&o.cacheAside, "cache-aside", false, "on a GET miss, SET the key (cache-aside pattern)")
	flag.DurationVar(&o.ttl, "ttl", 0, "TTL for written keys (0 = none)")
	flag.Float64Var(&o.rate, "rate", 0, "target total ops/s (0 = as fast as possible)")
	flag.IntVar(&o.seqLen, "seq-len", 4, "sequence: keys per session (e.g. profile -> orders -> cart -> recs)")
	flag.StringVar(&o.jsonOut, "json", "", "write the result as JSON to this file")
	flag.IntVar(&o.pipeline, "pipeline", 1, "commands per round trip")
	flag.BoolVar(&o.preloadOnly, "preload-only", false, "only preload the keyspace, then exit")
	report := flag.String("report", "", "print a Markdown table summarising the result JSON files in this directory, then exit")
	flag.Parse()
	o.addrs = strings.Split(addrs, ",")
	if *report != "" {
		if err := printReport(*report); err != nil {
			fmt.Fprintln(os.Stderr, "cpbench:", err)
			os.Exit(1)
		}
		return
	}
	if o.preloadOnly {
		if err := preload(o, func(key string) [][]byte {
			return [][]byte{[]byte("SET"), []byte(key), make([]byte, o.valueSize)}
		}); err != nil {
			fmt.Fprintln(os.Stderr, "cpbench:", err)
			os.Exit(1)
		}
		return
	}

	res, err := run(o)
	if err != nil {
		fmt.Fprintln(os.Stderr, "cpbench:", err)
		os.Exit(1)
	}
	printResult(res)
	if o.jsonOut != "" {
		_ = os.MkdirAll(filepath.Dir(o.jsonOut), 0o755)
		b, _ := json.MarshalIndent(res, "", "  ")
		if err := os.WriteFile(o.jsonOut, b, 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "cpbench:", err)
			os.Exit(1)
		}
	}
}

// keyGen produces the key for the next request of one client.
type keyGen struct {
	o     *opts
	r     *rand.Rand
	zipf  *rand.Zipf
	start time.Time
	seq   []string // pending keys of the current session
}

func newGen(o *opts, seed uint64, start time.Time) *keyGen {
	r := rand.New(rand.NewPCG(seed, seed*7+1))
	g := &keyGen{o: o, r: r, start: start}
	if o.keys > 1 {
		g.zipf = rand.NewZipf(r, math.Max(o.zipfS, 1.0001), 1, uint64(o.keys-1))
	}
	return g
}

func (g *keyGen) next() string {
	o := g.o
	switch o.dist {
	case "uniform":
		return fmt.Sprintf("key:%d", g.r.IntN(o.keys))
	case "hotkey":
		if g.r.Float64() < o.hotFrac {
			return fmt.Sprintf("hot:%d", g.r.IntN(o.hotKeys))
		}
		return fmt.Sprintf("key:%d", g.r.IntN(o.keys))
	case "shifting":
		// Zipf popularity whose ranking is rotated every shiftEvery, so the
		// set of hot keys changes abruptly during the run.
		phase := int(time.Since(g.start) / o.shiftEvery)
		k := (int(g.zipf.Uint64()) + phase*(o.keys/7+13)) % o.keys
		return fmt.Sprintf("key:%d", k)
	case "sequence":
		// Sessions: pick an entity (zipf-popular), then read its related
		// keys in a fixed order — the pattern prewarming can learn.
		if len(g.seq) == 0 {
			e := g.zipf.Uint64()
			kinds := []string{"profile", "orders", "cart", "recs", "reviews", "wishlist"}
			for i := 0; i < o.seqLen && i < len(kinds); i++ {
				g.seq = append(g.seq, fmt.Sprintf("%s:%d", kinds[i], e))
			}
		}
		k := g.seq[0]
		g.seq = g.seq[1:]
		return k
	default: // zipf
		return fmt.Sprintf("key:%d", g.zipf.Uint64())
	}
}

type clientStats struct {
	get, set observability.Histogram
}

func dial(o opts, i int) (do func(args ...[]byte) ([]byte, bool, error), pipe func([][][]byte) error, closeFn func(), err error) {
	if o.cluster {
		cc, err := client.NewCluster(o.addrs...)
		if err != nil {
			return nil, nil, nil, err
		}
		return func(args ...[]byte) ([]byte, bool, error) {
				key := string(args[1])
				c := cc.For(key)
				v, err := c.Do(args...)
				return v.Str, v.Type == '$', err
			}, func(cmds [][][]byte) error {
				_, err := cc.For(string(cmds[0][1])).Pipeline(cmds)
				return err
			}, cc.Close, nil
	}
	c := client.New(o.addrs[i%len(o.addrs)])
	if err := c.Ping(); err != nil {
		return nil, nil, nil, err
	}
	return func(args ...[]byte) ([]byte, bool, error) {
		v, err := c.Do(args...)
		return v.Str, v.Type == '$', err
	}, func(cmds [][][]byte) error { _, err := c.Pipeline(cmds); return err }, c.Close, nil
}

func run(o opts) (*Result, error) {
	value := make([]byte, o.valueSize)
	for i := range value {
		value[i] = byte('a' + i%26)
	}
	setArgs := func(key string) [][]byte {
		if o.ttl > 0 {
			return [][]byte{[]byte("SET"), []byte(key), value, []byte("PX"), []byte(fmt.Sprint(o.ttl.Milliseconds()))}
		}
		return [][]byte{[]byte("SET"), []byte(key), value}
	}

	if o.preload && o.dist != "sequence" {
		fmt.Fprintf(os.Stderr, "preloading %d keys...\n", o.keys)
		if err := preload(o, setArgs); err != nil {
			return nil, err
		}
	}

	var (
		measuring             atomic.Bool
		stop                  atomic.Bool
		ops, gets, sets, hits atomic.Uint64
		errs                  atomic.Uint64
		errMu                 sync.Mutex
		firstErrs             []string
		perSec                atomic.Pointer[observability.Histogram]
	)
	perSec.Store(&observability.Histogram{})
	stats := make([]*clientStats, o.clients)
	var wg sync.WaitGroup
	start := time.Now()
	var interval time.Duration
	if o.rate > 0 {
		interval = time.Duration(float64(time.Second) * float64(o.clients) / o.rate)
	}
	for i := 0; i < o.clients; i++ {
		do, pipe, closeFn, err := dial(o, i)
		if err != nil {
			return nil, fmt.Errorf("client %d: %w", i, err)
		}
		st := &clientStats{}
		stats[i] = st
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			defer closeFn()
			g := newGen(&o, uint64(i+1), start)
			next := time.Now()
			for !stop.Load() {
				if interval > 0 {
					if d := time.Until(next); d > 0 {
						time.Sleep(d)
					}
					next = next.Add(interval)
				}
				if o.pipeline > 1 {
					cmds := make([][][]byte, o.pipeline)
					for j := range cmds {
						cmds[j] = [][]byte{[]byte("GET"), []byte(g.next())}
					}
					t0 := time.Now()
					err := pipe(cmds)
					d := time.Since(t0)
					if measuring.Load() {
						if err != nil {
							errs.Add(1)
							continue
						}
						st.get.Observe(d / time.Duration(o.pipeline))
						ops.Add(uint64(o.pipeline))
						gets.Add(uint64(o.pipeline))
					}
					continue
				}
				key := g.next()
				isRead := o.dist == "sequence" || g.r.Float64() < o.read
				t0 := time.Now()
				var err error
				hit := false
				if isRead {
					_, hit, err = do([]byte("GET"), []byte(key))
					if err == nil && !hit && o.cacheAside {
						_, _, err = do(setArgs(key)...)
					}
				} else {
					_, _, err = do(setArgs(key)...)
				}
				d := time.Since(t0)
				if !measuring.Load() {
					continue
				}
				if err != nil {
					if errs.Add(1) <= 5 {
						errMu.Lock()
						firstErrs = append(firstErrs, err.Error())
						errMu.Unlock()
					}
					if errors.Is(err, os.ErrDeadlineExceeded) {
						time.Sleep(10 * time.Millisecond)
					}
					continue
				}
				ops.Add(1)
				if isRead {
					gets.Add(1)
					if hit {
						hits.Add(1)
					}
					st.get.Observe(d)
				} else {
					sets.Add(1)
					st.set.Observe(d)
				}
				perSec.Load().Observe(d)
			}
		}(i)
	}

	fmt.Fprintf(os.Stderr, "warming up %v...\n", o.warmup)
	time.Sleep(o.warmup)
	measuring.Store(true)
	mStart := time.Now()
	var timeline []Tick
	var lastOps, lastGets, lastHits uint64
	for sec := 1; time.Since(mStart) < o.duration; sec++ {
		time.Sleep(time.Until(mStart.Add(time.Duration(sec) * time.Second)))
		o2, g2, h2 := ops.Load(), gets.Load(), hits.Load()
		p99 := perSec.Swap(&observability.Histogram{}).Summary().P99
		hr := 0.0
		if g2 > lastGets {
			hr = float64(h2-lastHits) / float64(g2-lastGets)
		}
		timeline = append(timeline, Tick{T: sec, Ops: o2 - lastOps, HitRatio: hr, P99us: p99})
		fmt.Fprintf(os.Stderr, "  t=%2ds  %8d ops/s  hit=%5.1f%%  p99=%.0fµs\n", sec, o2-lastOps, hr*100, p99)
		lastOps, lastGets, lastHits = o2, g2, h2
	}
	measuring.Store(false)
	elapsed := time.Since(mStart).Seconds()
	stop.Store(true)
	wg.Wait()

	var get, set, all observability.Histogram
	for _, st := range stats {
		get.Merge(&st.get)
		set.Merge(&st.set)
		all.Merge(&st.get)
		all.Merge(&st.set)
	}
	res := &Result{Name: o.name, Started: start, Duration: elapsed, Ops: ops.Load(), Gets: gets.Load(), Sets: sets.Load(),
		Errors: errs.Load(), Throughput: float64(ops.Load()) / elapsed, Timeline: timeline, FirstErrors: firstErrs,
		Latency: map[string]observability.Summary{"get": get.Summary(), "set": set.Summary(), "all": all.Summary()},
		Options: map[string]any{"addrs": o.addrs, "cluster_client": o.cluster, "clients": o.clients, "keys": o.keys,
			"value_size": o.valueSize, "read_ratio": o.read, "dist": o.dist, "zipf_s": o.zipfS, "hot_frac": o.hotFrac,
			"cache_aside": o.cacheAside, "ttl_ms": o.ttl.Milliseconds(), "pipeline": o.pipeline, "rate": o.rate}}
	if g := gets.Load(); g > 0 {
		res.HitRatio = float64(hits.Load()) / float64(g)
	}
	return res, nil
}

func preload(o opts, setArgs func(string) [][]byte) error {
	workers := 16
	var wg sync.WaitGroup
	var failed atomic.Value
	prefix := "key:"
	n := o.keys
	if o.dist == "hotkey" {
		// hot keys plus the normal keyspace
		do, _, closeFn, err := dial(o, 0)
		if err != nil {
			return err
		}
		for i := 0; i < o.hotKeys; i++ {
			if _, _, err := do(setArgs(fmt.Sprintf("hot:%d", i))...); err != nil {
				return err
			}
		}
		closeFn()
	}
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			_, pipe, closeFn, err := dial(o, w)
			if err != nil {
				failed.Store(err)
				return
			}
			defer closeFn()
			var batch [][][]byte
			for i := w; i < n; i += workers {
				batch = append(batch, setArgs(fmt.Sprintf("%s%d", prefix, i)))
				if len(batch) == 100 || i+workers >= n {
					if o.cluster {
						for _, c := range batch {
							if err := pipe([][][]byte{c}); err != nil {
								failed.Store(err)
								return
							}
						}
					} else if err := pipe(batch); err != nil {
						failed.Store(err)
						return
					}
					batch = batch[:0]
				}
			}
		}(w)
	}
	wg.Wait()
	if err, ok := failed.Load().(error); ok {
		return err
	}
	return nil
}

func printResult(r *Result) {
	fmt.Printf("\n== %s ==\n", r.Name)
	fmt.Printf("throughput   %.0f ops/s over %.1fs (%d ops, %d errors)\n", r.Throughput, r.Duration, r.Ops, r.Errors)
	fmt.Printf("hit ratio    %.2f%% (%d GETs)\n", r.HitRatio*100, r.Gets)
	for _, k := range []string{"get", "set"} {
		s := r.Latency[k]
		if s.Count == 0 {
			continue
		}
		fmt.Printf("%-4s latency p50=%.0fµs p95=%.0fµs p99=%.0fµs p99.9=%.0fµs max=%.0fµs\n", k, s.P50, s.P95, s.P99, s.P999, s.Max)
	}
	for _, e := range r.FirstErrors {
		fmt.Println("error:", e)
	}
}
