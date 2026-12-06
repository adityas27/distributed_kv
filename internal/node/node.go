// Package node assembles a CachePilot node: storage engine, persistence,
// cluster membership, request routing, replication, rebalancing, the
// intelligence layer, and the client/cluster/HTTP servers.
package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"runtime"
	"runtime/metrics"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adityas27/distributed_kv/internal/cluster"
	"github.com/adityas27/distributed_kv/internal/config"
	"github.com/adityas27/distributed_kv/internal/engine"
	"github.com/adityas27/distributed_kv/internal/intelligence"
	"github.com/adityas27/distributed_kv/internal/persistence"
	"github.com/adityas27/distributed_kv/internal/ring"
	"github.com/adityas27/distributed_kv/internal/server"
)

// Node is one CachePilot process.
type Node struct {
	cfg config.Config
	id  string
	log *slog.Logger

	store   *engine.Store
	persist *persistence.Manager
	clock   cluster.Clock
	pool    *cluster.Pool
	members *cluster.Membership
	repl    *Replicator
	rebal   *rebalancer
	intel   *intelligence.Engine
	origin  *origin
	metrics *nodeMetrics

	clientSrv  *server.Server
	clusterSrv *server.Server
	httpSrv    *http.Server
	httpLn     net.Listener

	recovery  persistence.RecoveryStats
	started   time.Time
	stopping  atomic.Bool
	closeOnce sync.Once
	done      chan struct{}

	recentPrefetch sync.Map // key -> time.Time

	cpuMu      sync.Mutex
	cpuLast    float64
	cpuLastT   time.Time
	cpuPercent float64
}

// New builds a node from cfg (which must have been Finalize()d), recovering
// persisted state and binding all listeners. Call Start to begin serving.
func New(cfg config.Config, log *slog.Logger) (*Node, error) {
	if log == nil {
		log = slog.Default()
	}
	log = log.With("node", cfg.Node.ID)
	policy, ok := engine.ParsePolicy(cfg.Cache.EvictionPolicy)
	if !ok {
		return nil, fmt.Errorf("unknown eviction policy %q", cfg.Cache.EvictionPolicy)
	}
	n := &Node{cfg: cfg, id: cfg.Node.ID, log: log, started: time.Now(), done: make(chan struct{})}
	n.metrics = newNodeMetrics()
	n.store = engine.New(engine.Config{Shards: cfg.Cache.Shards, MaxMemory: int64(cfg.Cache.MaxMemory),
		MaxKeys: cfg.Cache.MaxKeys, Policy: policy})

	if cfg.Persistence.Enabled {
		fsync, err := persistence.ParseFsync(cfg.Persistence.Fsync)
		if err != nil {
			return nil, err
		}
		m, st, err := persistence.Open(persistence.Options{Dir: cfg.Node.DataDir, Fsync: fsync,
			SnapshotInterval: cfg.Persistence.SnapshotInterval.D(), SnapshotWALBytes: int64(cfg.Persistence.SnapshotWALSize),
			Logger: log}, storeTarget{n})
		if err != nil {
			n.store.Close()
			return nil, fmt.Errorf("persistence: %w", err)
		}
		n.persist, n.recovery = m, st
		n.clock.Observe(st.MaxVersion)
		log.Info("recovered state", "keys", n.store.Len(), "snapshot_records", st.SnapshotRecords,
			"wal_records", st.WALRecords, "truncated_bytes", st.TruncatedBytes, "took", st.Duration.Round(time.Millisecond))
	}

	n.pool = cluster.NewPool(cfg.Cluster.PeerPoolSize, cfg.Cluster.RequestTimeout.D())
	adv := cfg.Network.AdvertiseAddr
	self := cluster.Member{
		ID:          cfg.Node.ID,
		ClientAddr:  net.JoinHostPort(adv, strconv.Itoa(cfg.Network.ClientPort)),
		ClusterAddr: net.JoinHostPort(adv, strconv.Itoa(cfg.Network.ClusterPort)),
		HTTPAddr:    net.JoinHostPort(adv, strconv.Itoa(cfg.Network.HTTPPort)),
		Role:        cfg.Node.Role,
		Incarnation: uint64(time.Now().UnixNano()),
		CostPerHour: cfg.Node.CostPerHour,
	}
	n.members = cluster.New(cluster.Options{
		Self: self, Seeds: cfg.Cluster.Seeds, VNodes: cfg.Cluster.VirtualNodes,
		HeartbeatInterval: cfg.Cluster.HeartbeatInterval.D(), SuspectTimeout: cfg.Cluster.SuspectTimeout.D(),
		DeadTimeout: cfg.Cluster.DeadTimeout.D(), Pool: n.pool, Logger: log,
		LocalLoad: n.localLoad,
		LocalHot:  func() []cluster.HotKey { return n.intel.LocalTop() },
	})
	n.repl = newReplicator(n)
	n.rebal = newRebalancer(n)
	if cfg.Origin.URL != "" {
		n.origin = newOrigin(cfg.Origin, n.metrics)
	}
	n.intel = intelligence.New(cfg.Intelligence, actuator{n}, n.members, n.store, log)

	n.clientSrv = server.New(server.Options{Name: "client", MaxConns: cfg.Network.MaxClients,
		IdleTimeout: cfg.Network.IdleTimeout.D(), Logger: log}, clientHandler{n})
	n.clusterSrv = server.New(server.Options{Name: "cluster", Internal: true, MaxConns: 4096, Logger: log}, clusterHandler{n})
	if err := n.clusterSrv.Listen(cfg.ClusterListen()); err != nil {
		n.closeStorage()
		return nil, fmt.Errorf("cluster port: %w", err)
	}
	if err := n.clientSrv.Listen(cfg.ClientListen()); err != nil {
		n.clusterSrv.Close()
		n.closeStorage()
		return nil, fmt.Errorf("client port: %w", err)
	}
	ln, err := net.Listen("tcp", cfg.HTTPListen())
	if err != nil {
		n.clientSrv.Close()
		n.clusterSrv.Close()
		n.closeStorage()
		return nil, fmt.Errorf("http port: %w", err)
	}
	n.httpLn = ln
	n.httpSrv = &http.Server{Handler: n.httpHandler(), ReadHeaderTimeout: 5 * time.Second}
	return n, nil
}

// Start begins serving and joins the cluster.
func (n *Node) Start() {
	go func() {
		if err := n.clusterSrv.Serve(); err != nil {
			n.log.Error("cluster server stopped", "err", err)
		}
	}()
	go func() {
		if err := n.clientSrv.Serve(); err != nil {
			n.log.Error("client server stopped", "err", err)
		}
	}()
	go func() {
		if err := n.httpSrv.Serve(n.httpLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			n.log.Error("http server stopped", "err", err)
		}
	}()
	n.repl.start()
	n.rebal.start()
	n.members.OnRingChange(n.rebal.onRingChange)
	n.members.Start()
	n.intel.Start()
	n.log.Info("node started", "client", n.clientSrv.Addr().String(), "cluster", n.clusterSrv.Addr().String(),
		"http", n.httpLn.Addr().String(), "advertise", n.cfg.Network.AdvertiseAddr, "role", n.cfg.Node.Role,
		"intelligence", n.intel.Mode().String(), "seeds", n.cfg.Cluster.Seeds)
}

// ID returns the node ID.
func (n *Node) ID() string { return n.id }

// Addrs returns the bound client, cluster and HTTP addresses.
func (n *Node) Addrs() (client, cluster, httpAddr string) {
	return n.clientSrv.Addr().String(), n.clusterSrv.Addr().String(), n.httpLn.Addr().String()
}

// Store exposes the local engine (tests, benchmarks).
func (n *Node) Store() *engine.Store { return n.store }

// Membership exposes the membership view (tests).
func (n *Node) Membership() *cluster.Membership { return n.members }

// Intelligence exposes the intelligence engine (tests).
func (n *Node) Intelligence() *intelligence.Engine { return n.intel }

// Done is closed after Shutdown completes.
func (n *Node) Done() <-chan struct{} { return n.done }

func (n *Node) ring() *ring.Ring { return n.members.Ring() }

// Shutdown stops the node gracefully. With handoff, the node first leaves the
// ring and pushes the data it owns to the remaining owners, then announces
// its departure so peers re-route immediately instead of waiting for failure
// detection.
func (n *Node) Shutdown(handoff bool) {
	n.closeOnce.Do(func() {
		n.stopping.Store(true)
		n.log.Info("shutting down", "handoff", handoff)
		n.clientSrv.Close()
		if handoff && n.ring().Len() > 1 {
			n.members.Leave()
			n.rebal.runNow()
		}
		n.members.AnnounceLeave()
		n.members.Stop()
		n.intel.Stop()
		n.rebal.close()
		n.repl.close()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = n.httpSrv.Shutdown(ctx)
		cancel()
		n.clusterSrv.Close()
		n.pool.Close()
		n.closeStorage()
		n.log.Info("shutdown complete")
		close(n.done)
	})
}

// Kill stops the node abruptly without handoff, announcement or final
// snapshot — used by tests to emulate a crash within one process.
func (n *Node) Kill() {
	n.closeOnce.Do(func() {
		n.stopping.Store(true)
		n.members.Stop()
		n.clientSrv.Close()
		n.clusterSrv.Close()
		n.intel.Stop()
		n.rebal.close()
		n.repl.close()
		_ = n.httpSrv.Close()
		n.pool.Close()
		if n.persist != nil {
			_ = n.persist.Close(false)
		}
		n.store.Close()
		close(n.done)
	})
}

func (n *Node) closeStorage() {
	if n.persist != nil {
		if err := n.persist.Close(true); err != nil {
			n.log.Error("closing persistence", "err", err)
		}
	}
	n.store.Close()
}

// Snapshot forces a persistence snapshot.
func (n *Node) Snapshot() error {
	if n.persist == nil {
		return errors.New("persistence disabled")
	}
	return n.persist.Snapshot()
}

// ---- persistence adapter ---------------------------------------------------

type storeTarget struct{ n *Node }

func (t storeTarget) ApplyRecord(r persistence.Record) {
	switch r.Op {
	case persistence.OpSet:
		t.n.store.Apply(engine.Item{Key: r.Key, Value: r.Value, ExpireAt: r.ExpireAt, Version: r.Version})
	case persistence.OpDelete:
		t.n.store.Delete(r.Key, r.Version)
	}
}

func (t storeTarget) EachRecord(emit func(persistence.Record) error) error {
	var err error
	t.n.store.Range(func(it engine.Item) bool {
		err = emit(persistence.Record{Op: persistence.OpSet, Key: it.Key, Value: it.Value, ExpireAt: it.ExpireAt, Version: it.Version})
		return err == nil
	})
	return err
}

// errPersistence is returned to clients when a mutation could not be logged:
// the write is in memory but not durable, so it is not acknowledged as OK.
var errPersistence = errors.New("ERR persistence failure: write not durable")

func (n *Node) logSet(it engine.Item) error {
	if n.persist == nil {
		return nil
	}
	if err := n.persist.Append(persistence.Record{Op: persistence.OpSet, Key: it.Key, Value: it.Value, ExpireAt: it.ExpireAt, Version: it.Version}); err != nil {
		n.metrics.walErrors.Add(1)
		n.log.Error("wal append failed", "err", err)
		return errPersistence
	}
	return nil
}

func (n *Node) logDelete(key string, version uint64) error {
	if n.persist == nil {
		return nil
	}
	if err := n.persist.Append(persistence.Record{Op: persistence.OpDelete, Key: key, Version: version}); err != nil {
		n.metrics.walErrors.Add(1)
		n.log.Error("wal append failed", "err", err)
		return errPersistence
	}
	return nil
}

// ---- load reporting ---------------------------------------------------------

func (n *Node) localLoad() cluster.Load {
	now := time.Now()
	m := n.metrics
	gets := m.getRate.Update(m.gets.Load(), now)
	sets := m.setRate.Update(m.sets.Load()+m.dels.Load(), now)
	fwd := m.fwdRate.Update(m.forwarded.Load(), now)
	st := n.store.Stats()
	return cluster.Load{OpsPerSec: gets + sets, GetsPerSec: gets, SetsPerSec: sets, FwdPerSec: fwd,
		Keys: st.Keys, MemUsed: st.MemoryUsed, MemMax: st.MemoryMax, HitRatio: st.HitRatio,
		CPUPercent: n.cpu(now), Goroutines: runtime.NumGoroutine()}
}

// cpu estimates process CPU utilisation (% of one core) from runtime metrics.
func (n *Node) cpu(now time.Time) float64 {
	sample := []metrics.Sample{{Name: "/cpu/classes/total:cpu-seconds"}, {Name: "/cpu/classes/idle:cpu-seconds"}}
	metrics.Read(sample)
	if sample[0].Value.Kind() != metrics.KindFloat64 {
		return 0
	}
	busy := sample[0].Value.Float64() - sample[1].Value.Float64()
	n.cpuMu.Lock()
	defer n.cpuMu.Unlock()
	if !n.cpuLastT.IsZero() {
		dt := now.Sub(n.cpuLastT).Seconds()
		if dt > 0.2 {
			n.cpuPercent = (busy - n.cpuLast) / dt * 100
			n.cpuLast, n.cpuLastT = busy, now
		}
	} else {
		n.cpuLast, n.cpuLastT = busy, now
	}
	return n.cpuPercent
}

// Hostname for display.
func hostname() string {
	h, _ := os.Hostname()
	return h
}
