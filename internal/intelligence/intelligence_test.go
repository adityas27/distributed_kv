package intelligence

import (
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/adityas27/distributed_kv/internal/cluster"
	"github.com/adityas27/distributed_kv/internal/config"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func TestSpaceSavingFindsHeavyHitters(t *testing.T) {
	ss := NewSpaceSaving(64)
	r := rand.New(rand.NewPCG(1, 1))
	z := rand.NewZipf(r, 1.2, 1, 100000)
	truth := map[string]int{}
	for i := 0; i < 200000; i++ {
		k := fmt.Sprint("k", z.Uint64())
		truth[k]++
		ss.Add(k, 1)
	}
	top := ss.Top(10)
	for i := 0; i < 5; i++ {
		want := fmt.Sprint("k", i)
		found := false
		for _, c := range top {
			if c.Key == want {
				found = true
				if c.Count < float64(truth[want]) || c.Count-c.Err > float64(truth[want]) {
					t.Errorf("%s: estimate %.0f (err %.0f) does not bound true count %d", want, c.Count, c.Err, truth[want])
				}
			}
		}
		if !found {
			t.Errorf("heavy hitter %s missing from top-10", want)
		}
	}
}

func TestHoltTracksTrend(t *testing.T) {
	h := NewHolt(0.5, 0.3)
	for i := 0; i < 20; i++ {
		h.Update(float64(100 + 50*i)) // linear ramp
	}
	f := h.Forecast(3)
	want := float64(100 + 50*22)
	if f < want*0.9 || f > want*1.1 {
		t.Fatalf("forecast %.0f, want ~%.0f", f, want)
	}
	for i := 0; i < 30; i++ {
		h.Update(0)
	}
	if h.Forecast(3) > 50 {
		t.Fatalf("forecast did not decay: %.0f", h.Forecast(3))
	}
}

func TestMarkovPredicts(t *testing.T) {
	m := NewMarkov(100, 4)
	for i := 0; i < 10; i++ {
		m.Observe("page:1", "page:2")
	}
	m.Observe("page:1", "page:9")
	p := m.Predict("page:1", 0.5, 3)
	if len(p) != 1 || p[0] != "page:2" {
		t.Fatalf("predict %v", p)
	}
	if m.Predict("unknown", 0.1, 1) != nil {
		t.Fatal("prediction for unseen key")
	}
	for i := 0; i < 500; i++ {
		m.Observe(fmt.Sprint("a", i), "b")
	}
	if m.Len() > 100 {
		t.Fatalf("markov grew to %d states", m.Len())
	}
	m.Decay()
}

// fakeAct records actuator calls.
type fakeAct struct {
	mu                sync.Mutex
	primary           bool
	promoted, demoted []string
	prefetched        []string
	roles             map[string]string
	origin            bool
}

func (f *fakeAct) IsPrimary(string) bool { return f.primary }
func (f *fakeAct) PromoteHot(k string) {
	f.mu.Lock()
	f.promoted = append(f.promoted, k)
	f.mu.Unlock()
}
func (f *fakeAct) DemoteHot(k string) { f.mu.Lock(); f.demoted = append(f.demoted, k); f.mu.Unlock() }
func (f *fakeAct) Prefetch(k string) {
	f.mu.Lock()
	f.prefetched = append(f.prefetched, k)
	f.mu.Unlock()
}
func (f *fakeAct) RefreshAhead(string)                 {}
func (f *fakeAct) ApplyTTL(string, time.Duration) bool { return true }
func (f *fakeAct) HasOrigin() bool                     { return f.origin }
func (f *fakeAct) SetRole(id, role string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.roles == nil {
		f.roles = map[string]string{}
	}
	f.roles[id] = role
	return nil
}

func testCfg(mode string) config.IntelligenceConfig {
	c := config.Default().Intelligence
	c.Mode = mode
	c.SampleRate = 1
	c.Window = config.Duration(time.Second)
	c.HotKeys.ThresholdOps = 100
	c.Prewarm.Enabled = true
	return c
}

func feed(e *Engine, key string, n int) {
	for i := 0; i < n; i++ {
		e.Record(Event{Op: OpGet, Key: key})
		if i%1000 == 999 {
			e.ProcessPending()
		}
	}
}

func TestHotKeyDetectionPromotionAndCooling(t *testing.T) {
	act := &fakeAct{primary: true}
	e := New(testCfg("active"), act, nil, nil, quiet)
	now := time.Now()
	feed(e, "hot", 500) // 500 ops/s > threshold 100
	feed(e, "warm", 20) // below threshold
	e.RunWindow(now)
	if !e.IsHot("hot") || e.IsHot("warm") {
		t.Fatalf("hot set wrong: %+v", e.Status().Hot)
	}
	if len(act.promoted) != 1 || act.promoted[0] != "hot" {
		t.Fatalf("promotions %v", act.promoted)
	}
	if !e.ReplicateToAll("hot") || !e.ServeLocally("hot") {
		t.Fatal("hot key not marked for extra replication")
	}
	// hysteresis: still hot at 60% of threshold
	feed(e, "hot", 60)
	e.RunWindow(now.Add(time.Second))
	if !e.IsHot("hot") {
		t.Fatal("key dropped despite hysteresis")
	}
	// cools: no traffic for several windows
	for i := 2; i < 8; i++ {
		e.RunWindow(now.Add(time.Duration(i) * time.Second))
	}
	if e.IsHot("hot") || len(act.demoted) != 1 {
		t.Fatalf("not demoted: hot=%v demoted=%v", e.IsHot("hot"), act.demoted)
	}
	if !e.ReplicateToAll("hot") {
		t.Fatal("grace period should keep replicating to all briefly after cooling")
	}
}

func TestPredictedHotKeyOnRamp(t *testing.T) {
	act := &fakeAct{primary: true}
	e := New(testCfg("active"), act, nil, nil, quiet)
	now := time.Now()
	// 20, 40, 60, 80 ops/s: never above 100 yet, but trending there
	for i, n := range []int{20, 40, 60, 80} {
		feed(e, "rising", n)
		e.RunWindow(now.Add(time.Duration(i) * time.Second))
	}
	st := e.Status()
	if len(st.Hot) != 1 || !st.Hot[0].Predicted {
		t.Fatalf("ramp not predicted: %+v", st.Hot)
	}
}

func TestMonitorModeDoesNotAct(t *testing.T) {
	act := &fakeAct{primary: true, origin: true}
	e := New(testCfg("monitor"), act, nil, nil, quiet)
	feed(e, "hot", 500)
	e.RunWindow(time.Now())
	if !e.IsHot("hot") {
		t.Fatal("monitor mode should still detect")
	}
	if len(act.promoted) != 0 || e.ReplicateToAll("hot") || e.ServeLocally("hot") {
		t.Fatal("monitor mode must not act")
	}
	if d := e.Status().Decisions; len(d) == 0 || d[0].Executed {
		t.Fatalf("decision log %+v", d)
	}
}

func TestPrewarmPrefetchesSuccessor(t *testing.T) {
	act := &fakeAct{primary: true, origin: true}
	e := New(testCfg("active"), act, nil, nil, quiet)
	for i := 0; i < 5; i++ {
		e.Record(Event{Op: OpGet, Key: "b", Prev: "a"})
	}
	e.Record(Event{Op: OpGet, Key: "a"})
	e.ProcessPending()
	found := false
	for _, k := range act.prefetched {
		if k == "b" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected prefetch of b, got %v", act.prefetched)
	}
}

func TestRecordNeverBlocks(t *testing.T) {
	e := New(testCfg("active"), &fakeAct{}, nil, nil, quiet)
	// the loop is not running, so the queue fills and further events drop
	start := time.Now()
	for i := 0; i < 200000; i++ {
		e.Record(Event{Op: OpGet, Key: "k"})
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("Record too slow")
	}
	if e.Status().Dropped == 0 {
		t.Fatal("expected drops when the analyser is behind")
	}
}

func TestSamplingRate(t *testing.T) {
	c := testCfg("monitor")
	c.SampleRate = 0.1
	e := New(c, &fakeAct{}, nil, nil, quiet)
	for i := 0; i < 100000; i++ {
		e.Record(Event{Op: OpGet, Key: "k"})
		if i%5000 == 0 {
			e.ProcessPending()
		}
	}
	e.ProcessPending()
	got := e.Status().Events
	if got < 8000 || got > 12000 {
		t.Fatalf("sampled %d of 100000 at 10%%", got)
	}
	// rate estimate is rescaled by the sample rate
	e.RunWindow(time.Now())
	top := e.LocalTop()
	if len(top) == 0 || top[0].Rate < 80000 || top[0].Rate > 120000 {
		t.Fatalf("rescaled rate %+v", top)
	}
}

func members(ops float64, active, standby int) []cluster.Member {
	var out []cluster.Member
	for i := 0; i < active; i++ {
		out = append(out, cluster.Member{ID: fmt.Sprintf("a%d", i), Role: cluster.RoleActive, State: cluster.StateAlive,
			CostPerHour: float64(i + 1), Load: cluster.Load{OpsPerSec: ops / float64(active), MemMax: 1 << 30}})
	}
	for i := 0; i < standby; i++ {
		out = append(out, cluster.Member{ID: fmt.Sprintf("s%d", i), Role: cluster.RoleStandby, State: cluster.StateAlive,
			CostPerHour: float64(5 - i)})
	}
	return out
}

func TestAutoscalerScaleOutCheapestStandby(t *testing.T) {
	act := &fakeAct{}
	cfg := config.Default().Intelligence.Autoscale
	cfg.TargetOpsPerNode = 1000
	cfg.Cooldown = 0
	var decisions []Decision
	a := NewAutoscaler(cfg, time.Second, act, func(d Decision) { decisions = append(decisions, d) })
	now := time.Now()
	for i := 0; i < 3; i++ {
		a.Evaluate(now.Add(time.Duration(i)*time.Second), members(2500, 2, 2), "a0", true) // util 125%
	}
	if act.roles["s1"] != cluster.RoleActive {
		t.Fatalf("expected cheapest standby s1 activated, got %v (decisions %+v)", act.roles, decisions)
	}
}

func TestAutoscalerScaleInMostExpensive(t *testing.T) {
	act := &fakeAct{}
	cfg := config.Default().Intelligence.Autoscale
	cfg.TargetOpsPerNode = 1000
	cfg.Cooldown = 0
	cfg.MinNodes = 2
	a := NewAutoscaler(cfg, time.Second, act, func(Decision) {})
	now := time.Now()
	for i := 0; i < 6; i++ {
		a.Evaluate(now.Add(time.Duration(i)*time.Second), members(100, 3, 0), "a0", true)
	}
	if act.roles["a2"] != cluster.RoleStandby || len(act.roles) != 1 {
		t.Fatalf("expected most expensive a2 released, got %v", act.roles)
	}
	// never below MinNodes, never the leader itself
	act.roles = nil
	for i := 0; i < 12; i++ {
		a.Evaluate(now.Add(time.Duration(10+i)*time.Second), members(10, 2, 1), "a0", true)
	}
	if len(act.roles) != 0 {
		t.Fatalf("scaled below min nodes: %v", act.roles)
	}
}

func TestAutoscalerPredictsRamp(t *testing.T) {
	act := &fakeAct{}
	cfg := config.Default().Intelligence.Autoscale
	cfg.TargetOpsPerNode = 1000
	cfg.Cooldown = 0
	cfg.Horizon = config.Duration(10 * time.Second)
	a := NewAutoscaler(cfg, time.Second, act, func(Decision) {})
	now := time.Now()
	// load ramps 300 -> 700 on 1 node: current util stays < 80% but the
	// forecast crosses it, so a standby is activated ahead of the peak.
	for i := 0; i < 6; i++ {
		ops := 300 + 80*float64(i)
		a.Evaluate(now.Add(time.Duration(i)*time.Second), members(ops, 1, 1), "a0", true)
	}
	if act.roles["s0"] != cluster.RoleActive {
		t.Fatalf("predictive scale-out did not happen: %+v", a.Status())
	}
}

// A one-second burst that has already ended must not trigger a scale-out,
// even though Holt's trend term extrapolates it far into the future.
func TestAutoscalerIgnoresEndedBurst(t *testing.T) {
	act := &fakeAct{}
	cfg := config.Default().Intelligence.Autoscale
	cfg.TargetOpsPerNode = 15000
	cfg.Cooldown = 0
	a := NewAutoscaler(cfg, time.Second, act, func(Decision) {})
	now := time.Now()
	for i, ops := range []float64{0, 0, 0, 50000, 20, 20, 20, 20, 20, 20} {
		a.Evaluate(now.Add(time.Duration(i)*time.Second), members(ops, 3, 1), "a0", true)
	}
	if len(act.roles) != 0 {
		t.Fatalf("short burst caused scaling: %v (status %+v)", act.roles, a.Status())
	}
}
