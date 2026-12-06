// Command cachepilot runs one CachePilot cache node.
//
//	cachepilot --config configs/node1.yaml
//	cachepilot --config configs/node1.yaml --advertise 192.168.1.20 --seeds 192.168.1.10:7101
package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/adityas27/distributed_kv/internal/config"
	"github.com/adityas27/distributed_kv/internal/node"
	"github.com/adityas27/distributed_kv/internal/observability"
)

func main() {
	var (
		cfgPath    = flag.String("config", "", "path to YAML config (optional)")
		id         = flag.String("id", "", "node id (overrides node.id)")
		dataDir    = flag.String("data-dir", "", "data directory (overrides node.data_dir)")
		role       = flag.String("role", "", "active | standby")
		bind       = flag.String("bind", "", "bind address (overrides network.bind_addr)")
		advertise  = flag.String("advertise", "", "address other nodes/clients use to reach this node")
		clientPort = flag.Int("client-port", -1, "client (RESP) port")
		clusterPrt = flag.Int("cluster-port", -1, "cluster (node-to-node) port")
		httpPort   = flag.Int("http-port", -1, "HTTP monitoring port")
		seeds      = flag.String("seeds", "", "comma-separated seed cluster addresses host:port")
		intel      = flag.String("intelligence", "", "off | monitor | active")
		eviction   = flag.String("eviction", "", "lru | lfu | adaptive")
		maxMem     = flag.String("max-memory", "", "memory budget, e.g. 256MB")
		noPersist  = flag.Bool("no-persistence", false, "disable WAL and snapshots")
		origin     = flag.String("origin", "", "read-through origin URL template, e.g. http://host:7300/kv/{key}")
		noHandoff  = flag.Bool("no-handoff", false, "on shutdown, do not hand data off to other nodes")
		logLevel   = flag.String("log-level", "", "debug | info | warn | error")
	)
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fatal(err)
	}
	set := func(dst *string, v string) {
		if v != "" {
			*dst = v
		}
	}
	set(&cfg.Node.ID, *id)
	set(&cfg.Node.DataDir, *dataDir)
	set(&cfg.Node.Role, *role)
	set(&cfg.Network.BindAddr, *bind)
	set(&cfg.Network.AdvertiseAddr, *advertise)
	set(&cfg.Intelligence.Mode, *intel)
	set(&cfg.Cache.EvictionPolicy, *eviction)
	set(&cfg.Origin.URL, *origin)
	set(&cfg.Log.Level, *logLevel)
	if *clientPort >= 0 {
		cfg.Network.ClientPort = *clientPort
	}
	if *clusterPrt >= 0 {
		cfg.Network.ClusterPort = *clusterPrt
	}
	if *httpPort >= 0 {
		cfg.Network.HTTPPort = *httpPort
	}
	if *seeds != "" {
		cfg.Cluster.Seeds = strings.Split(*seeds, ",")
	}
	if *maxMem != "" {
		v, err := config.ParseByteSize(*maxMem)
		if err != nil {
			fatal(err)
		}
		cfg.Cache.MaxMemory = config.ByteSize(v)
	}
	if *noPersist {
		cfg.Persistence.Enabled = false
	}
	if err := cfg.Finalize(); err != nil {
		fatal(err)
	}

	log := observability.NewLogger(cfg.Log.Level, cfg.Log.Format)
	n, err := node.New(cfg, log)
	if err != nil {
		fatal(err)
	}
	n.Start()
	c, cl, h := n.Addrs()
	fmt.Printf("CachePilot node %q ready\n  client  %s (RESP: redis-cli -h %s -p %d)\n  cluster %s\n  monitor http://%s:%d/\n",
		cfg.Node.ID, c, cfg.Network.AdvertiseAddr, cfg.Network.ClientPort, cl, cfg.Network.AdvertiseAddr, cfg.Network.HTTPPort)
	_ = h

	sig := make(chan os.Signal, 2)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	select {
	case <-sig:
		go func() {
			<-sig
			fmt.Fprintln(os.Stderr, "forced exit")
			os.Exit(1)
		}()
		n.Shutdown(!*noHandoff)
	case <-n.Done():
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "cachepilot:", err)
	os.Exit(1)
}
