package node

import (
	"encoding/json"
	"fmt"
	"net/http"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/adityas27/distributed_kv/internal/cluster"
	"github.com/adityas27/distributed_kv/internal/engine"
	"github.com/adityas27/distributed_kv/internal/observability"
)

// NodeStatus is the per-node payload of /api/node.
type NodeStatus struct {
	ID          string                           `json:"id"`
	Host        string                           `json:"host"`
	Role        string                           `json:"role"`
	Leader      bool                             `json:"leader"`
	Uptime      string                           `json:"uptime"`
	Addrs       map[string]string                `json:"addrs"`
	Engine      engine.Stats                     `json:"engine"`
	Load        cluster.Load                     `json:"load"`
	Latency     map[string]observability.Summary `json:"latency"`
	Counters    map[string]uint64                `json:"counters"`
	Replication map[string]any                   `json:"replication"`
	Rebalance   map[string]any                   `json:"rebalance"`
	Persistence map[string]any                   `json:"persistence,omitempty"`
	Recovery    any                              `json:"recovery,omitempty"`
	Connections map[string]int64                 `json:"connections"`
	Config      map[string]any                   `json:"config"`
	MemRuntime  uint64                           `json:"go_heap_bytes"`
}

func (n *Node) nodeStatus() NodeStatus {
	m := n.metrics
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	self := n.members.Self()
	active, _ := n.clientSrv.Stats()
	st := NodeStatus{
		ID: n.id, Host: hostname(), Role: self.Role, Leader: n.members.IsLeader(),
		Uptime: time.Since(n.started).Round(time.Second).String(),
		Addrs:  map[string]string{"client": self.ClientAddr, "cluster": self.ClusterAddr, "http": self.HTTPAddr},
		Engine: n.store.Stats(), Load: self.Load,
		Latency: map[string]observability.Summary{"get": m.getLat.Summary(), "set": m.setLat.Summary(),
			"del": m.delLat.Summary(), "forward": m.fwdLat.Summary()},
		Counters: map[string]uint64{
			"gets": m.gets.Load(), "sets": m.sets.Load(), "dels": m.dels.Load(),
			"forwarded": m.forwarded.Load(), "forward_errors": m.fwdErrors.Load(), "served_for_peers": m.served.Load(),
			"hot_local_reads": m.hotLocal.Load(), "origin_fetches": m.originFetches.Load(), "origin_errors": m.originErrors.Load(),
			"prefetch_loaded": m.prefetchLoaded.Load(), "prefetch_hits": m.prefetchHits.Load(), "refresh_ahead": m.refreshed.Load(),
			"wal_errors": m.walErrors.Load(),
		},
		Replication: map[string]any{"factor": n.cfg.Cluster.ReplicationFactor, "mode": n.cfg.Cluster.ReplicationMode,
			"sent": n.repl.sent.Load(), "failed": n.repl.failed.Load(), "dropped": n.repl.dropped.Load(),
			"batches": n.repl.batches.Load(), "applied_from_peers": m.replApplied.Load(), "timeouts": m.replTimeouts.Load(),
			"hints_pending": n.repl.pendingHints(), "hints_repaired": n.repl.repaired.Load()},
		Rebalance:   n.rebal.status(),
		Connections: map[string]int64{"clients": active},
		Config: map[string]any{"eviction": n.cfg.Cache.EvictionPolicy, "max_memory": int64(n.cfg.Cache.MaxMemory),
			"read_policy": n.cfg.Cluster.ReadPolicy, "intelligence": n.cfg.Intelligence.Mode, "persistence": n.cfg.Persistence.Enabled,
			"fsync": n.cfg.Persistence.Fsync, "origin": n.cfg.Origin.URL != ""},
		MemRuntime: ms.HeapAlloc,
	}
	if st.Load.OpsPerSec == 0 && st.Load.MemMax == 0 {
		st.Load = n.localLoad()
	}
	if n.persist != nil {
		st.Persistence = n.persist.Info()
		st.Recovery = n.recovery
	}
	return st
}

// ClusterView is the payload of /api/cluster.
type ClusterView struct {
	Self      string             `json:"self"`
	Leader    string             `json:"leader"`
	Ring      []string           `json:"ring"`
	Ownership map[string]float64 `json:"ownership"`
	Members   []cluster.Member   `json:"members"`
	Events    []cluster.Event    `json:"events"`
}

func (n *Node) clusterView() ClusterView {
	r := n.ring()
	ms := n.members.Members()
	for i := range ms {
		ms[i].Hot = nil
	}
	ev := n.members.Events()
	if len(ev) > 50 {
		ev = ev[len(ev)-50:]
	}
	return ClusterView{Self: n.id, Leader: n.members.Leader(), Ring: r.Nodes(), Ownership: r.Ownership(), Members: ms, Events: ev}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func (n *Node) httpHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(observability.DashboardHTML)
	})
	fonts := http.FileServerFS(observability.Fonts)
	mux.HandleFunc("GET /fonts/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "public, max-age=86400")
		fonts.ServeHTTP(w, r)
	})
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{"status": "ok", "node": n.id, "ring": n.ring().Nodes()})
	})
	mux.HandleFunc("GET /api/node", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, n.nodeStatus()) })
	mux.HandleFunc("GET /api/cluster", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, n.clusterView()) })
	mux.HandleFunc("GET /api/intelligence", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, n.intel.Status()) })
	mux.HandleFunc("GET /api/topology", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, n.topology()) })
	mux.HandleFunc("GET /api/overview", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, n.overview()) })
	mux.HandleFunc("GET /metrics", n.prometheus)
	mux.HandleFunc("POST /api/admin/role", func(w http.ResponseWriter, r *http.Request) {
		id, role := r.URL.Query().Get("node"), r.URL.Query().Get("role")
		if id == "" {
			id = n.id
		}
		if err := n.members.SetRole(id, role); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		writeJSON(w, map[string]string{"node": id, "role": role})
	})
	mux.HandleFunc("POST /api/admin/snapshot", func(w http.ResponseWriter, r *http.Request) {
		if err := n.Snapshot(); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeJSON(w, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("POST /api/admin/leave", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]string{"status": "leaving"})
		go n.Shutdown(true)
	})
	return mux
}

// Overview aggregates every member's status for the dashboard. The fan-out
// happens server-side so the browser only talks to one node.
type Overview struct {
	Cluster      ClusterView  `json:"cluster"`
	Nodes        []NodeStatus `json:"nodes"`
	Unreachable  []string     `json:"unreachable"`
	Intelligence any          `json:"intelligence"`
	Generated    time.Time    `json:"generated"`
}

var overviewClient = &http.Client{Timeout: 800 * time.Millisecond}

func (n *Node) overview() Overview {
	ov := Overview{Cluster: n.clusterView(), Generated: time.Now()}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, m := range ov.Cluster.Members {
		if m.ID == n.id {
			mu.Lock()
			ov.Nodes = append(ov.Nodes, n.nodeStatus())
			mu.Unlock()
			continue
		}
		if m.State == cluster.StateDead || m.State == cluster.StateLeft {
			mu.Lock()
			ov.Unreachable = append(ov.Unreachable, m.ID)
			mu.Unlock()
			continue
		}
		wg.Add(1)
		go func(m cluster.Member) {
			defer wg.Done()
			resp, err := overviewClient.Get("http://" + m.HTTPAddr + "/api/node")
			if err != nil {
				mu.Lock()
				ov.Unreachable = append(ov.Unreachable, m.ID)
				mu.Unlock()
				return
			}
			defer resp.Body.Close()
			var st NodeStatus
			if json.NewDecoder(resp.Body).Decode(&st) == nil {
				mu.Lock()
				ov.Nodes = append(ov.Nodes, st)
				mu.Unlock()
			}
		}(m)
	}
	// the leader's intelligence view carries the autoscaler state
	leader := n.members.Leader()
	if leader == n.id {
		ov.Intelligence = n.intel.Status()
	} else if lm, ok := n.members.Member(leader); ok {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := overviewClient.Get("http://" + lm.HTTPAddr + "/api/intelligence")
			if err != nil {
				return
			}
			defer resp.Body.Close()
			var v any
			if json.NewDecoder(resp.Body).Decode(&v) == nil {
				mu.Lock()
				ov.Intelligence = v
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if ov.Intelligence == nil {
		ov.Intelligence = n.intel.Status()
	}
	sort.Slice(ov.Nodes, func(i, j int) bool { return ov.Nodes[i].ID < ov.Nodes[j].ID })
	return ov
}

// prometheus exposes metrics in the Prometheus text format.
func (n *Node) prometheus(w http.ResponseWriter, r *http.Request) {
	st := n.nodeStatus()
	var b strings.Builder
	g := func(name, help string, v any) {
		fmt.Fprintf(&b, "# HELP cachepilot_%s %s\n# TYPE cachepilot_%s gauge\ncachepilot_%s{node=%q} %v\n", name, help, name, name, n.id, v)
	}
	g("keys", "Number of keys held locally.", st.Engine.Keys)
	g("memory_used_bytes", "Estimated memory used by entries.", st.Engine.MemoryUsed)
	g("hits_total", "Local cache hits.", st.Engine.Hits)
	g("misses_total", "Local cache misses.", st.Engine.Misses)
	g("evictions_total", "Evicted entries.", st.Engine.Evictions)
	g("expired_total", "Expired entries.", st.Engine.Expired)
	for k, v := range st.Counters {
		g(k+"_total", "Counter "+k+".", v)
	}
	for op, s := range st.Latency {
		for q, v := range map[string]float64{"0.5": s.P50, "0.95": s.P95, "0.99": s.P99} {
			fmt.Fprintf(&b, "cachepilot_latency_us{node=%q,op=%q,quantile=%q} %.1f\n", n.id, op, q, v)
		}
	}
	g("ops_per_second", "Smoothed request rate.", st.Load.OpsPerSec)
	g("ring_nodes", "Data-owning nodes in the ring.", len(n.ring().Nodes()))
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = w.Write([]byte(b.String()))
}

// Status returns this node's status (as served by /api/node).
func (n *Node) Status() NodeStatus { return n.nodeStatus() }
