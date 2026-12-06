package node_test

import (
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"testing"
	"time"

	"github.com/adityas27/distributed_kv/internal/config"
	"github.com/adityas27/distributed_kv/internal/node"
	"github.com/adityas27/distributed_kv/pkg/client"
)

// These tests run several nodes inside one process, communicating over real
// TCP sockets on 127.0.0.1 ("simulated network"). Multi-process tests live in
// test/e2e and the multi-PC procedure in docs/TESTING.md.

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

type spec struct {
	id                      string
	clientPort, clusterPort int
	httpPort                int
	dir                     string
}

type tcluster struct {
	t     *testing.T
	specs map[string]*spec
	nodes map[string]*node.Node
	mod   func(*config.Config)
	seeds []string
}

func logger() *slog.Logger {
	if os.Getenv("CP_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newCluster(t *testing.T, n int, mod func(*config.Config)) *tcluster {
	c := &tcluster{t: t, specs: map[string]*spec{}, nodes: map[string]*node.Node{}, mod: mod}
	for i := 1; i <= n; i++ {
		c.add(fmt.Sprintf("n%d", i), nil)
	}
	c.waitRing(n)
	t.Cleanup(c.stopAll)
	return c
}

// add creates and starts a node (reusing the spec, i.e. ports and data dir,
// if the id was used before — that is a restart).
func (c *tcluster) add(id string, extra func(*config.Config)) *node.Node {
	t := c.t
	s, ok := c.specs[id]
	if !ok {
		s = &spec{id: id, clientPort: freePort(t), clusterPort: freePort(t), httpPort: freePort(t), dir: t.TempDir()}
		c.specs[id] = s
		if len(c.seeds) < 3 {
			c.seeds = append(c.seeds, fmt.Sprintf("127.0.0.1:%d", s.clusterPort))
		}
	}
	cfg := config.Default()
	cfg.Node.ID = id
	cfg.Node.DataDir = s.dir
	cfg.Network.BindAddr = "127.0.0.1"
	cfg.Network.AdvertiseAddr = "127.0.0.1"
	cfg.Network.ClientPort, cfg.Network.ClusterPort, cfg.Network.HTTPPort = s.clientPort, s.clusterPort, s.httpPort
	cfg.Cluster.Seeds = c.seeds
	cfg.Cluster.HeartbeatInterval = config.Duration(50 * time.Millisecond)
	cfg.Cluster.SuspectTimeout = config.Duration(250 * time.Millisecond)
	cfg.Cluster.DeadTimeout = config.Duration(600 * time.Millisecond)
	cfg.Cluster.RequestTimeout = config.Duration(time.Second)
	cfg.Persistence.Fsync = "no"
	if c.mod != nil {
		c.mod(&cfg)
	}
	if extra != nil {
		extra(&cfg)
	}
	if err := cfg.Finalize(); err != nil {
		t.Fatal(err)
	}
	var nd *node.Node
	var err error
	for attempt := 0; attempt < 20; attempt++ { // ports may linger briefly after a restart
		nd, err = node.New(cfg, logger().With("t", t.Name()))
		if err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	nd.Start()
	c.nodes[id] = nd
	return nd
}

func (c *tcluster) client(id string) *client.Client {
	cl := client.New(fmt.Sprintf("127.0.0.1:%d", c.specs[id].clientPort))
	c.t.Cleanup(cl.Close)
	return cl
}

func (c *tcluster) kill(id string) {
	c.nodes[id].Kill()
	delete(c.nodes, id)
}

func (c *tcluster) stopAll() {
	for id, n := range c.nodes {
		n.Kill()
		delete(c.nodes, id)
	}
}

// waitRing waits until every running node sees a ring of size n.
func (c *tcluster) waitRing(n int) {
	c.t.Helper()
	eventually(c.t, 10*time.Second, func() string {
		for id, nd := range c.nodes {
			if got := nd.Membership().Ring().Len(); got != n {
				return fmt.Sprintf("%s sees ring of %d, want %d", id, got, n)
			}
		}
		return ""
	})
}

// eventually retries cond until it returns "" or the timeout expires.
func eventually(t *testing.T, timeout time.Duration, cond func() string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	msg := ""
	for time.Now().Before(deadline) {
		if msg = cond(); msg == "" {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v: %s", timeout, msg)
}

// copies counts which nodes hold key locally.
func (c *tcluster) copies(key string) []string {
	var out []string
	for id, nd := range c.nodes {
		if _, ok := nd.Store().Peek(key); ok {
			out = append(out, id)
		}
	}
	return out
}

func (c *tcluster) any() *node.Node {
	for _, n := range c.nodes {
		return n
	}
	return nil
}
