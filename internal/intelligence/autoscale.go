package intelligence

import (
	"fmt"
	"os/exec"
	"runtime"
	"sort"
	"sync"
	"time"

	"github.com/adityas27/distributed_kv/internal/cluster"
	"github.com/adityas27/distributed_kv/internal/config"
)

// AutoscaleStatus is reported on the dashboard.
type AutoscaleStatus struct {
	Enabled        bool    `json:"enabled"`
	ActiveNodes    int     `json:"active_nodes"`
	StandbyNodes   int     `json:"standby_nodes"`
	ClusterOps     float64 `json:"cluster_ops"`
	ForecastOps    float64 `json:"forecast_ops"`
	Utilisation    float64 `json:"utilisation"`
	MemUtilisation float64 `json:"mem_utilisation"`
	CostPerHour    float64 `json:"cost_per_hour"`
	Recommendation string  `json:"recommendation"`
	LastAction     string  `json:"last_action"`
}

// Autoscaler implements predictive, cost-aware scaling decisions.
//
// Each window the cluster leader sums the load reported by active members,
// forecasts it Horizon ahead with Holt smoothing, and compares the larger of
// (current, forecast) with capacity = active nodes x TargetOpsPerNode. The
// forecast only counts when current utilisation is at least half the high
// watermark, so short bursts that have already ended do not trigger scaling.
//
//   - Scale out when utilisation > HighWatermark (or memory > MemoryHigh) for
//     3 consecutive windows: activate the cheapest standby node; if there is
//     none, run ScaleOutCommand (if configured) to provision one, otherwise
//     just record the recommendation.
//   - Scale in when utilisation < LowWatermark for 6 consecutive windows:
//     move the most expensive active node (never the leader itself) back to
//     standby; its data is handed off by the rebalancer.
//
// Physical provisioning is optional: standby nodes give a fully automatic
// demo on fixed hardware, and the command hooks integrate with real infra.
type Autoscaler struct {
	cfg    config.AutoscaleConfig
	window time.Duration
	act    Actuator
	decide func(Decision)

	mu      sync.Mutex
	holt    *Holt
	highRun int
	lowRun  int
	lastAct time.Time
	status  AutoscaleStatus
}

func NewAutoscaler(cfg config.AutoscaleConfig, window time.Duration, act Actuator, decide func(Decision)) *Autoscaler {
	return &Autoscaler{cfg: cfg, window: window, act: act, decide: decide, holt: NewHolt(0.4, 0.2),
		status: AutoscaleStatus{Enabled: cfg.Enabled, Recommendation: "steady"}}
}

func (a *Autoscaler) Status() AutoscaleStatus {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.status
}

// Evaluate runs one decision step. When execute is false (monitor mode)
// decisions are recorded as recommendations only.
func (a *Autoscaler) Evaluate(now time.Time, members []cluster.Member, selfID string, execute bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var active, standby []cluster.Member
	var ops, mem, memMax, cost float64
	for _, m := range members {
		if m.State != cluster.StateAlive && m.State != cluster.StateSuspect {
			continue
		}
		ops += m.Load.OpsPerSec
		if m.Role == cluster.RoleActive {
			active = append(active, m)
			mem += float64(m.Load.MemUsed)
			memMax += float64(m.Load.MemMax)
			cost += m.CostPerHour
		} else {
			standby = append(standby, m)
		}
	}
	a.holt.Update(ops)
	steps := float64(a.cfg.Horizon.D()) / float64(a.window)
	forecast := a.holt.Forecast(steps)
	capacity := float64(max(len(active), 1)) * a.cfg.TargetOpsPerNode
	util := max(ops, forecast) / capacity
	memUtil := 0.0
	if memMax > 0 {
		memUtil = mem / memMax
	}
	a.status = AutoscaleStatus{Enabled: true, ActiveNodes: len(active), StandbyNodes: len(standby), ClusterOps: ops,
		ForecastOps: forecast, Utilisation: util, MemUtilisation: memUtil, CostPerHour: cost,
		Recommendation: "steady", LastAction: a.status.LastAction}

	// The forecast may only bring a scale-out forward when current load is
	// already substantial: a trend extrapolated from a short burst that has
	// already ended must not provision capacity (seen in demo rehearsal).
	curUtil := ops / capacity
	forecastHigh := util > a.cfg.HighWatermark && curUtil >= a.cfg.HighWatermark/2
	high := curUtil > a.cfg.HighWatermark || forecastHigh || (a.cfg.MemoryHigh > 0 && memUtil > a.cfg.MemoryHigh)
	low := util < a.cfg.LowWatermark && (a.cfg.MemoryHigh <= 0 || memUtil < a.cfg.MemoryHigh*0.6)
	if high {
		a.highRun++
	} else {
		a.highRun = 0
	}
	if low {
		a.lowRun++
	} else {
		a.lowRun = 0
	}
	cooling := now.Sub(a.lastAct) < a.cfg.Cooldown.D()

	switch {
	case a.highRun >= 3 && len(active) < a.cfg.MaxNodes:
		a.status.Recommendation = "scale-out"
		if cooling {
			return
		}
		detail := fmt.Sprintf("load %.0f ops/s, forecast %.0f, capacity %.0f (util %.0f%%, mem %.0f%%)", ops, forecast, capacity, util*100, memUtil*100)
		if len(standby) > 0 {
			sort.Slice(standby, func(i, j int) bool { return standby[i].CostPerHour < standby[j].CostPerHour })
			target := standby[0]
			ok := false
			if execute {
				ok = a.act.SetRole(target.ID, cluster.RoleActive) == nil
			}
			a.record(now, "scale-out", target.ID, detail+fmt.Sprintf("; activating cheapest standby ($%.2f/h)", target.CostPerHour), ok)
		} else if a.cfg.ScaleOutCommand != "" {
			if execute {
				runHook(a.cfg.ScaleOutCommand)
			}
			a.record(now, "scale-out", "provisioner", detail+"; ran scale_out_command", execute)
		} else {
			a.record(now, "scale-out", "operator", detail+"; no standby node available - add a node", false)
		}
	case a.lowRun >= 6 && len(active) > max(a.cfg.MinNodes, 1):
		a.status.Recommendation = "scale-in"
		if cooling {
			return
		}
		sort.Slice(active, func(i, j int) bool {
			if active[i].CostPerHour == active[j].CostPerHour {
				return active[i].ID > active[j].ID
			}
			return active[i].CostPerHour > active[j].CostPerHour
		})
		for _, cand := range active {
			if cand.ID == selfID {
				continue
			}
			detail := fmt.Sprintf("load %.0f ops/s, forecast %.0f, capacity %.0f (util %.0f%%); releasing most expensive node ($%.2f/h)", ops, forecast, capacity, util*100, cand.CostPerHour)
			ok := false
			if execute {
				ok = a.act.SetRole(cand.ID, cluster.RoleStandby) == nil
				if ok && a.cfg.ScaleInCommand != "" {
					runHook(a.cfg.ScaleInCommand + " " + cand.ID)
				}
			}
			a.record(now, "scale-in", cand.ID, detail, ok)
			break
		}
	}
}

func (a *Autoscaler) record(now time.Time, kind, subject, detail string, executed bool) {
	a.lastAct = now
	a.highRun, a.lowRun = 0, 0
	a.status.LastAction = fmt.Sprintf("%s %s %s", now.Format("15:04:05"), kind, subject)
	a.decide(Decision{Time: now, Kind: kind, Subject: subject, Detail: detail, Executed: executed})
}

func runHook(command string) {
	var cmd *exec.Cmd
	if runtime.GOOS == "windows" {
		cmd = exec.Command("cmd", "/C", command)
	} else {
		cmd = exec.Command("sh", "-c", command)
	}
	_ = cmd.Start()
	go func() { _ = cmd.Wait() }()
}
