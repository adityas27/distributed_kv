// Package intelligence is CachePilot's asynchronous workload-analysis layer.
//
// The request path only calls Record, which samples the request and does a
// non-blocking channel send: if the analyser falls behind, events are dropped
// (and counted) rather than slowing GET/SET down. All analysis runs on one
// background goroutine. With mode "off" the node never calls Record at all.
//
// What it does each analysis window:
//
//   - Hot-key detection: Space-Saving top-K over sampled requests gives local
//     per-key rates; these are gossiped, and every node sums the reports into
//     a cluster-wide rate per key.
//   - Hot-key prediction: a Holt trend model per tracked key forecasts the
//     rate a few windows ahead, so a ramping key is promoted before it peaks.
//   - Replica allocation: when a key becomes hot its primary pushes it to
//     every active node and keeps replicating writes to all of them; every
//     node then serves reads for it locally (no forwarding hop). When it cools
//     the extra copies are dropped.
//   - Predictive prewarming: a Markov model of per-connection access
//     sequences prefetches likely-next keys from the origin (read-through).
//   - Adaptive TTL: refresh-ahead for hot keys near expiry; idle keys without
//     a TTL get one under memory pressure.
//   - Intelligent eviction: hot and predicted-hot keys are protected from
//     eviction under the "adaptive" policy.
//   - Autoscaling (leader only): see autoscale.go.
package intelligence

import (
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adityas27/distributed_kv/internal/cluster"
	"github.com/adityas27/distributed_kv/internal/config"
	"github.com/adityas27/distributed_kv/internal/engine"
)

type Mode int

const (
	ModeOff Mode = iota
	ModeMonitor
	ModeActive
)

func ParseMode(s string) Mode {
	switch s {
	case "monitor":
		return ModeMonitor
	case "active":
		return ModeActive
	}
	return ModeOff
}

func (m Mode) String() string {
	return [...]string{"off", "monitor", "active"}[m]
}

type Op uint8

const (
	OpGet Op = iota
	OpSet
	OpDel
)

// Event is one sampled request.
type Event struct {
	Op   Op
	Key  string
	Prev string // previous key read on the same connection
	Hit  bool
}

// Actuator is implemented by the node; it executes intelligence decisions.
type Actuator interface {
	IsPrimary(key string) bool
	PromoteHot(key string)
	DemoteHot(key string)
	Prefetch(key string)
	RefreshAhead(key string)
	ApplyTTL(key string, ttl time.Duration) bool
	HasOrigin() bool
	SetRole(nodeID, role string) error
}

// ClusterView is the read-only cluster information intelligence needs.
type ClusterView interface {
	HotReports(maxAge time.Duration) map[string][]cluster.HotKey
	IsLeader() bool
	Members() []cluster.Member
	SelfID() string
}

// Decision is an entry in the decision log shown on the dashboard.
type Decision struct {
	Time     time.Time `json:"time"`
	Kind     string    `json:"kind"`
	Subject  string    `json:"subject"`
	Detail   string    `json:"detail"`
	Executed bool      `json:"executed"`
}

// HotInfo describes a key in the hot set.
type HotInfo struct {
	Key       string    `json:"key"`
	Rate      float64   `json:"rate"`
	Forecast  float64   `json:"forecast"`
	Predicted bool      `json:"predicted"`
	Since     time.Time `json:"since"`
}

// Status is a snapshot for the monitoring API.
type Status struct {
	Mode         string           `json:"mode"`
	SampleRate   float64          `json:"sample_rate"`
	Windows      uint64           `json:"windows"`
	Events       uint64           `json:"events"`
	Dropped      uint64           `json:"dropped"`
	LocalTop     []cluster.HotKey `json:"local_top"`
	Hot          []HotInfo        `json:"hot"`
	MarkovStates int              `json:"markov_states"`
	Prefetches   uint64           `json:"prefetches"`
	Refreshes    uint64           `json:"refreshes"`
	ColdTTLs     uint64           `json:"cold_ttls"`
	Promotions   uint64           `json:"promotions"`
	Autoscale    AutoscaleStatus  `json:"autoscale"`
	Decisions    []Decision       `json:"decisions"`
}

type hotState struct {
	since     time.Time
	predicted bool
	rate      float64
	forecast  float64
}

// Engine is the intelligence layer instance of one node.
type Engine struct {
	mode  Mode
	cfg   config.IntelligenceConfig
	act   Actuator
	view  ClusterView
	store *engine.Store
	log   *slog.Logger

	sampleThreshold uint64
	events          chan Event
	dropped         atomic.Uint64
	processed       atomic.Uint64
	windows         atomic.Uint64
	prefetches      atomic.Uint64
	refreshes       atomic.Uint64
	coldTTLs        atomic.Uint64
	promotions      atomic.Uint64
	markovLen       atomic.Int64

	// published state, read lock-free by the request path
	hotSet     atomic.Pointer[map[string]struct{}]
	replicaSet atomic.Pointer[map[string]struct{}] // hot ∪ recently cooled (grace)
	localTop   atomic.Pointer[[]cluster.HotKey]

	// loop-owned state
	sketch    *SpaceSaving
	forecasts map[string]*Holt
	hot       map[string]*hotState
	cooled    map[string]time.Time
	markov    *Markov
	scaler    *Autoscaler

	mu        sync.Mutex
	decisions []Decision
	hotInfo   []HotInfo

	stop chan struct{}
	done chan struct{}
}

// New creates the engine. Start must be called to begin analysis.
func New(cfg config.IntelligenceConfig, act Actuator, view ClusterView, store *engine.Store, log *slog.Logger) *Engine {
	if log == nil {
		log = slog.Default()
	}
	e := &Engine{
		mode: ParseMode(cfg.Mode), cfg: cfg, act: act, view: view, store: store, log: log,
		sampleThreshold: uint64(cfg.SampleRate * float64(^uint64(0))),
		events:          make(chan Event, 1<<16),
		sketch:          NewSpaceSaving(max(cfg.HotKeys.TopK*8, 256)),
		forecasts:       map[string]*Holt{},
		hot:             map[string]*hotState{},
		cooled:          map[string]time.Time{},
		markov:          NewMarkov(100_000, 8),
		stop:            make(chan struct{}),
		done:            make(chan struct{}),
	}
	if cfg.SampleRate >= 1 {
		e.sampleThreshold = ^uint64(0)
	}
	e.scaler = NewAutoscaler(cfg.Autoscale, cfg.Window.D(), act, e.decide)
	empty := map[string]struct{}{}
	e.hotSet.Store(&empty)
	e.replicaSet.Store(&empty)
	var none []cluster.HotKey
	e.localTop.Store(&none)
	if e.mode != ModeOff && store != nil {
		store.SetProtector(e.IsHot)
	}
	return e
}

func (e *Engine) Mode() Mode { return e.mode }

// Enabled reports whether the request path should call Record.
func (e *Engine) Enabled() bool { return e != nil && e.mode != ModeOff }

// Record samples a request. It never blocks.
func (e *Engine) Record(ev Event) {
	if e.sampleThreshold != ^uint64(0) && rand.Uint64() > e.sampleThreshold {
		return
	}
	select {
	case e.events <- ev:
	default:
		e.dropped.Add(1)
	}
}

// IsHot reports whether key is in the cluster-wide hot set.
func (e *Engine) IsHot(key string) bool {
	if e == nil {
		return false
	}
	m := *e.hotSet.Load()
	if len(m) == 0 {
		return false
	}
	_, ok := m[key]
	return ok
}

// ReplicateToAll reports whether writes to key should go to every active
// node (hot, or cooled within the grace period).
func (e *Engine) ReplicateToAll(key string) bool {
	if e == nil || e.mode != ModeActive || !e.cfg.HotKeys.ExtraReplication {
		return false
	}
	m := *e.replicaSet.Load()
	if len(m) == 0 {
		return false
	}
	_, ok := m[key]
	return ok
}

// ServeLocally reports whether a non-owner may serve key from a local copy.
func (e *Engine) ServeLocally(key string) bool {
	return e != nil && e.mode == ModeActive && e.cfg.HotKeys.ExtraReplication && e.IsHot(key)
}

// LocalTop is this node's latest top-K report, gossiped to peers.
func (e *Engine) LocalTop() []cluster.HotKey {
	if e == nil {
		return nil
	}
	return *e.localTop.Load()
}

func (e *Engine) Start() {
	if e.mode == ModeOff {
		close(e.done)
		return
	}
	go e.loop()
}

func (e *Engine) Stop() {
	select {
	case <-e.stop:
	default:
		close(e.stop)
	}
	<-e.done
}

func (e *Engine) loop() {
	defer close(e.done)
	t := time.NewTicker(e.cfg.Window.D())
	defer t.Stop()
	for {
		select {
		case <-e.stop:
			return
		case ev := <-e.events:
			e.process(ev)
		case now := <-t.C:
			e.window(now)
		}
	}
}

func (e *Engine) process(ev Event) {
	e.processed.Add(1)
	e.sketch.Add(ev.Key, 1)
	if ev.Op != OpGet {
		return
	}
	if ev.Prev != "" {
		e.markov.Observe(ev.Prev, ev.Key)
	}
	if e.cfg.Prewarm.Enabled && e.act.HasOrigin() {
		for _, next := range e.markov.Predict(ev.Key, e.cfg.Prewarm.MinConfidence, 3) {
			if e.mode == ModeActive {
				e.prefetches.Add(1)
				e.act.Prefetch(next)
			}
		}
	}
}

// ProcessPending synchronously drains queued events (tests).
func (e *Engine) ProcessPending() {
	for {
		select {
		case ev := <-e.events:
			e.process(ev)
		default:
			return
		}
	}
}

// RunWindow runs one analysis window synchronously (tests and simulations).
func (e *Engine) RunWindow(now time.Time) { e.ProcessPending(); e.window(now) }

func (e *Engine) window(now time.Time) {
	e.windows.Add(1)
	winSec := e.cfg.Window.D().Seconds()
	scale := 1 / (e.cfg.SampleRate * winSec)

	// 1. local top-K rates for this window
	top := e.sketch.Top(e.cfg.HotKeys.TopK)
	local := make([]cluster.HotKey, 0, len(top))
	for _, c := range top {
		r := (c.Count - c.Err) * scale // lower bound, avoids Space-Saving overestimates
		if r <= 0 {
			continue
		}
		local = append(local, cluster.HotKey{Key: c.Key, Rate: r})
	}
	e.localTop.Store(&local)
	e.sketch.Reset()

	// 2. cluster-wide rates = own report + peers' latest reports
	global := map[string]float64{}
	for _, h := range local {
		global[h.Key] += h.Rate
	}
	if e.view != nil {
		for _, rep := range e.view.HotReports(3 * e.cfg.Window.D()) {
			for _, h := range rep {
				global[h.Key] += h.Rate
			}
		}
	}

	// 3. forecasts for tracked keys (keys that vanished observe 0)
	for k := range global {
		if _, ok := e.forecasts[k]; !ok {
			e.forecasts[k] = NewHolt(0.5, 0.3)
		}
	}
	horizon := 3.0 // windows ahead
	thr := e.cfg.HotKeys.ThresholdOps
	type cand struct {
		key            string
		rate, forecast float64
	}
	var cands []cand
	for k, h := range e.forecasts {
		r := global[k]
		h.Update(r)
		f := h.Forecast(horizon)
		if r < thr*0.05 && f < thr*0.05 && e.hot[k] == nil {
			delete(e.forecasts, k) // stop tracking cold keys
			continue
		}
		cands = append(cands, cand{k, r, f})
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].rate > cands[j].rate })

	// 4. hot set with hysteresis: enter at threshold (actual or forecast),
	//    leave below half the threshold.
	next := map[string]*hotState{}
	for _, c := range cands {
		if len(next) >= e.cfg.HotKeys.MaxHot {
			break
		}
		prev := e.hot[c.key]
		enter := c.rate >= thr || (c.forecast >= thr && h2(e.forecasts[c.key]))
		stay := prev != nil && (c.rate >= thr/2 || c.forecast >= thr/2)
		if !enter && !stay {
			continue
		}
		st := &hotState{since: now, rate: c.rate, forecast: c.forecast, predicted: c.rate < thr}
		if prev != nil {
			st.since = prev.since
			st.predicted = prev.predicted && c.rate < thr
		}
		next[c.key] = st
	}
	for k, st := range next {
		if e.hot[k] == nil {
			kind := "hot-key"
			detail := fmt.Sprintf("detected at %.0f ops/s cluster-wide", st.rate)
			if st.predicted {
				kind = "hot-key-predicted"
				detail = fmt.Sprintf("forecast %.0f ops/s (now %.0f)", st.forecast, st.rate)
			}
			// In active mode every node acts on a hot key (non-owners start
			// serving it locally); the key's primary performs the allocation.
			exec := e.mode == ModeActive && e.cfg.HotKeys.ExtraReplication
			if exec && e.act.IsPrimary(k) {
				e.act.PromoteHot(k)
				e.promotions.Add(1)
				detail += "; this node (primary) replicated it to all active nodes"
			} else if exec {
				detail += "; replicated to all active nodes by its primary, served locally here"
			}
			e.decide(Decision{Time: now, Kind: kind, Subject: k, Detail: detail, Executed: exec})
		}
		delete(e.cooled, k)
	}
	for k := range e.hot {
		if next[k] == nil {
			e.cooled[k] = now
			exec := false
			if e.mode == ModeActive && e.cfg.HotKeys.ExtraReplication {
				e.act.DemoteHot(k)
				exec = true
			}
			e.decide(Decision{Time: now, Kind: "hot-key-cooled", Subject: k, Detail: "extra replicas released", Executed: exec})
		}
	}
	e.hot = next

	// publish hot / replicate-to-all sets
	hs := make(map[string]struct{}, len(next))
	rs := make(map[string]struct{}, len(next)+len(e.cooled))
	info := make([]HotInfo, 0, len(next))
	for k, st := range next {
		hs[k] = struct{}{}
		rs[k] = struct{}{}
		info = append(info, HotInfo{Key: k, Rate: st.rate, Forecast: st.forecast, Predicted: st.predicted, Since: st.since})
	}
	grace := 5 * e.cfg.Window.D()
	for k, t := range e.cooled {
		if now.Sub(t) > grace {
			delete(e.cooled, k)
			continue
		}
		rs[k] = struct{}{}
	}
	sort.Slice(info, func(i, j int) bool { return info[i].Rate > info[j].Rate })
	e.hotSet.Store(&hs)
	e.replicaSet.Store(&rs)
	e.mu.Lock()
	e.hotInfo = info
	e.mu.Unlock()

	// 5. adaptive TTL
	if e.cfg.AdaptiveTTL.Enabled {
		e.adaptiveTTL(now, next)
	}

	// 6. prewarm model ageing
	if e.windows.Load()%60 == 0 {
		e.markov.Decay()
	}
	e.markovLen.Store(int64(e.markov.Len()))

	// 7. autoscaling (cluster leader only)
	if e.view != nil && e.view.IsLeader() && e.cfg.Autoscale.Enabled {
		e.scaler.Evaluate(now, e.view.Members(), e.view.SelfID(), e.mode == ModeActive)
	}
}

// h2 requires a few observations before trusting a forecast.
func h2(h *Holt) bool { return h != nil && h.N() >= 3 }

func (e *Engine) adaptiveTTL(now time.Time, hot map[string]*hotState) {
	if e.store == nil {
		return
	}
	cfg := e.cfg.AdaptiveTTL
	// refresh-ahead: hot keys we own that will expire within two windows
	if cfg.RefreshAhead && e.act.HasOrigin() {
		soon := now.Add(2 * e.cfg.Window.D()).UnixNano()
		for k := range hot {
			info, ok := e.store.Access(k)
			if !ok || info.ExpireAt == 0 || info.ExpireAt > soon || !e.act.IsPrimary(k) {
				continue
			}
			if e.mode == ModeActive {
				e.refreshes.Add(1)
				e.act.RefreshAhead(k)
			}
			e.decide(Decision{Time: now, Kind: "refresh-ahead", Subject: k, Detail: "hot key reloaded from origin before expiry", Executed: e.mode == ModeActive})
		}
	}
	// cold TTL under memory pressure
	max := e.store.Config().MaxMemory
	if cfg.ColdTTL.D() <= 0 || max <= 0 || float64(e.store.MemoryUsed())/float64(max) < cfg.MemoryPressure {
		return
	}
	idleBefore := now.Add(-cfg.IdleAfter.D()).UnixNano()
	applied := 0
	e.store.Sample(256, func(key string, info engine.AccessInfo) {
		if applied >= 64 || info.ExpireAt != 0 || info.LastAccess > idleBefore || hot[key] != nil {
			return
		}
		if e.mode == ModeActive && e.act.ApplyTTL(key, cfg.ColdTTL.D()) {
			applied++
			e.coldTTLs.Add(1)
		}
	})
	if applied > 0 {
		e.decide(Decision{Time: now, Kind: "adaptive-ttl", Subject: "idle keys", Detail: fmt.Sprintf("assigned %.0fs TTL to %.0f idle keys (memory pressure)", cfg.ColdTTL.D().Seconds(), float64(applied)), Executed: true})
	}
}

func (e *Engine) decide(d Decision) {
	e.mu.Lock()
	e.decisions = append(e.decisions, d)
	if len(e.decisions) > 200 {
		e.decisions = e.decisions[len(e.decisions)-200:]
	}
	e.mu.Unlock()
	e.log.Info("intelligence decision", "kind", d.Kind, "subject", d.Subject, "detail", d.Detail, "executed", d.Executed)
}

// Status returns a snapshot for the monitoring API.
func (e *Engine) Status() Status {
	st := Status{Mode: e.mode.String(), SampleRate: e.cfg.SampleRate, Windows: e.windows.Load(),
		Events: e.processed.Load(), Dropped: e.dropped.Load(), LocalTop: e.LocalTop(),
		Prefetches: e.prefetches.Load(), Refreshes: e.refreshes.Load(), ColdTTLs: e.coldTTLs.Load(),
		Promotions: e.promotions.Load(), MarkovStates: int(e.markovLen.Load()), Autoscale: e.scaler.Status()}
	e.mu.Lock()
	st.Hot = append([]HotInfo(nil), e.hotInfo...)
	st.Decisions = append([]Decision(nil), e.decisions...)
	e.mu.Unlock()
	if len(st.LocalTop) > 10 {
		st.LocalTop = st.LocalTop[:10]
	}
	return st
}
