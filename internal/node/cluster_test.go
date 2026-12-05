package node_test

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/adityas27/distributed_kv/internal/config"
	"github.com/adityas27/distributed_kv/pkg/client"
)

func TestSingleNodeCommands(t *testing.T) {
	c := newCluster(t, 1, nil)
	cl := c.client("n1")
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(cl.Ping())
	must(cl.Set("k", []byte("v1"), 0))
	if v, err := cl.Get("k"); err != nil || string(v) != "v1" {
		t.Fatalf("get %q %v", v, err)
	}
	if _, err := cl.Get("missing"); !errors.Is(err, client.ErrNil) {
		t.Fatalf("missing key: %v", err)
	}
	must(cl.Set("t", []byte("x"), 30*time.Second))
	if ttl, _ := cl.TTL("t"); ttl < 28 || ttl > 30 {
		t.Fatalf("ttl %d", ttl)
	}
	if ttl, _ := cl.TTL("k"); ttl != -1 {
		t.Fatalf("ttl of persistent key %d", ttl)
	}
	if v, _ := cl.DoStrings("PERSIST", "t"); v.Int != 1 {
		t.Fatal("persist failed")
	}
	if v, _ := cl.DoStrings("EXPIRE", "k", "100"); v.Int != 1 {
		t.Fatal("expire failed")
	}
	if v, _ := cl.DoStrings("EXISTS", "k", "t", "nope"); v.Int != 2 {
		t.Fatalf("exists %d", v.Int)
	}
	if v, _ := cl.DoStrings("MGET", "k", "nope"); len(v.Array) != 2 || string(v.Array[0].Str) != "v1" {
		t.Fatalf("mget %+v", v)
	}
	if ok, _ := cl.Del("k"); !ok {
		t.Fatal("del")
	}
	if ok, _ := cl.Del("k"); ok {
		t.Fatal("double del")
	}
	for _, bad := range [][]string{{"GET"}, {"SET", "k"}, {"SET", "k", "v", "EX", "-1"}, {"SET", "k", "v", "XX"}, {"NOPE"}} {
		if _, err := cl.DoStrings(bad...); err == nil {
			t.Errorf("%v: expected error", bad)
		}
	}
	// short-TTL key really expires
	must(cl.Set("short", []byte("x"), 100*time.Millisecond))
	time.Sleep(200 * time.Millisecond)
	if _, err := cl.Get("short"); !errors.Is(err, client.ErrNil) {
		t.Fatal("ttl not enforced")
	}
	// pipelining
	var cmds [][][]byte
	for i := 0; i < 50; i++ {
		cmds = append(cmds, [][]byte{[]byte("SET"), []byte(fmt.Sprint("p", i)), []byte("v")})
	}
	if res, err := cl.Pipeline(cmds); err != nil || len(res) != 50 {
		t.Fatalf("pipeline %v", err)
	}
	if v, _ := cl.DoStrings("DBSIZE"); v.Int != 51 {
		t.Fatalf("dbsize %d", v.Int)
	}
}

func writeKeys(t *testing.T, cl *client.Client, n int, prefix string) {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := cl.Set(fmt.Sprintf("%s%d", prefix, i), []byte(fmt.Sprintf("val-%d", i)), 0); err != nil {
			t.Fatal(err)
		}
	}
}

func checkReadable(t *testing.T, cl *client.Client, n int, prefix string) {
	t.Helper()
	for i := 0; i < n; i++ {
		v, err := cl.Get(fmt.Sprintf("%s%d", prefix, i))
		if err != nil || string(v) != fmt.Sprintf("val-%d", i) {
			t.Fatalf("key %s%d: %q %v", prefix, i, v, err)
		}
	}
}

// every key must be held by exactly its ring owners
func checkPlacement(t *testing.T, c *tcluster, n int, prefix string, rf int) {
	t.Helper()
	eventually(t, 10*time.Second, func() string {
		r := c.any().Membership().Ring()
		for i := 0; i < n; i++ {
			k := fmt.Sprintf("%s%d", prefix, i)
			owners := r.Owners(k, rf)
			got := c.copies(k)
			sort.Strings(owners)
			sort.Strings(got)
			if strings.Join(owners, ",") != strings.Join(got, ",") {
				return fmt.Sprintf("%s: on %v, owners %v", k, got, owners)
			}
		}
		return ""
	})
}

func TestCrossNodeAccessAndReplication(t *testing.T) {
	c := newCluster(t, 3, nil)
	writeKeys(t, c.client("n1"), 300, "k")
	for _, id := range []string{"n1", "n2", "n3"} {
		checkReadable(t, c.client(id), 300, "k")
	}
	checkPlacement(t, c, 300, "k", 2)
	st := c.nodes["n1"].Status()
	if st.Counters["forwarded"] == 0 {
		t.Fatal("expected some requests to be forwarded")
	}
	// deletes replicate too
	cl := c.client("n2")
	for i := 0; i < 50; i++ {
		cl.Del(fmt.Sprint("k", i))
	}
	for i := 0; i < 50; i++ {
		if got := c.copies(fmt.Sprint("k", i)); len(got) != 0 {
			t.Fatalf("deleted key still on %v", got)
		}
	}
}

func TestNodeFailureAndRecovery(t *testing.T) {
	c := newCluster(t, 3, nil)
	writeKeys(t, c.client("n1"), 200, "k")
	checkPlacement(t, c, 200, "k", 2)

	c.kill("n2") // abrupt crash: no handoff, no goodbye
	c.waitRing(2)
	checkReadable(t, c.client("n1"), 200, "k")
	checkReadable(t, c.client("n3"), 200, "k")
	checkPlacement(t, c, 200, "k", 2) // replication factor restored

	// modify data while n2 is down
	cl := c.client("n3")
	for i := 0; i < 20; i++ {
		cl.Set(fmt.Sprint("k", i), []byte("changed"), 0)
		cl.Del(fmt.Sprint("k", 100+i))
	}

	// n2 restarts from its WAL with stale data and must catch up
	n2 := c.add("n2", nil)
	if n2.Store().Len() == 0 {
		t.Fatal("n2 recovered nothing from its WAL")
	}
	c.waitRing(3)
	eventually(t, 10*time.Second, func() string {
		r := n2.Membership().Ring()
		for i := 0; i < 20; i++ {
			k := fmt.Sprint("k", i)
			if r.IsOwner(k, "n2", 2) {
				if it, ok := n2.Store().Peek(k); !ok || string(it.Value) != "changed" {
					return k + " not updated on n2"
				}
			}
			d := fmt.Sprint("k", 100+i)
			if _, ok := n2.Store().Peek(d); ok {
				return d + " resurrected on n2"
			}
		}
		return ""
	})
	for _, id := range []string{"n1", "n2", "n3"} {
		cl := c.client(id)
		for i := 0; i < 20; i++ {
			if v, _ := cl.Get(fmt.Sprint("k", i)); string(v) != "changed" {
				t.Fatalf("%s reads stale k%d: %q", id, i, v)
			}
			if _, err := cl.Get(fmt.Sprint("k", 100+i)); !errors.Is(err, client.ErrNil) {
				t.Fatalf("%s reads deleted key", id)
			}
		}
	}
}

func TestDynamicJoinRebalances(t *testing.T) {
	c := newCluster(t, 3, nil)
	writeKeys(t, c.client("n1"), 1000, "k")
	checkPlacement(t, c, 1000, "k", 2)
	n4 := c.add("n4", nil)
	c.waitRing(4)
	checkPlacement(t, c, 1000, "k", 2)
	got := n4.Store().Len()
	// n4 should hold ~ 2/4 of keys (primary or replica for half of them)
	if got < 300 || got > 700 {
		t.Fatalf("n4 holds %d of 1000 keys after join", got)
	}
	checkReadable(t, c.client("n4"), 1000, "k")
}

func TestGracefulLeaveHandsOffData(t *testing.T) {
	// replication factor 1: without handoff, leaving would lose data
	c := newCluster(t, 3, func(cfg *config.Config) { cfg.Cluster.ReplicationFactor = 1 })
	writeKeys(t, c.client("n1"), 300, "k")
	c.nodes["n3"].Shutdown(true)
	delete(c.nodes, "n3")
	c.waitRing(2)
	checkReadable(t, c.client("n1"), 300, "k")
	checkPlacement(t, c, 300, "k", 1)
}

func TestStandbyNodeOwnsNothingUntilActivated(t *testing.T) {
	c := newCluster(t, 2, nil)
	writeKeys(t, c.client("n1"), 200, "k")
	sb := c.add("sb", func(cfg *config.Config) { cfg.Node.Role = "standby" })
	time.Sleep(500 * time.Millisecond)
	c.waitRing(2)
	if sb.Store().Len() != 0 {
		t.Fatalf("standby received %d keys", sb.Store().Len())
	}
	checkReadable(t, c.client("sb"), 200, "k") // standby still routes requests
	if err := c.nodes["n1"].Membership().SetRole("sb", "active"); err != nil {
		t.Fatal(err)
	}
	c.waitRing(3)
	checkPlacement(t, c, 200, "k", 2)
	if sb.Store().Len() == 0 {
		t.Fatal("activated node received no data")
	}
}

// Concurrent writers through different entry nodes; afterwards every replica
// of every key must hold the same version (convergence).
func TestConcurrentWritesConverge(t *testing.T) {
	c := newCluster(t, 3, nil)
	ids := []string{"n1", "n2", "n3"}
	var wg sync.WaitGroup
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			cl := c.client(ids[g%3])
			r := rand.New(rand.NewPCG(uint64(g), 3))
			for i := 0; i < 400; i++ {
				k := fmt.Sprint("c", r.IntN(50))
				if r.IntN(10) == 0 {
					cl.Del(k)
				} else if err := cl.Set(k, []byte(fmt.Sprintf("g%d-%d", g, i)), 0); err != nil {
					t.Error(err)
					return
				}
				cl.Get(k)
			}
		}(g)
	}
	wg.Wait()
	eventually(t, 5*time.Second, func() string {
		for i := 0; i < 50; i++ {
			k := fmt.Sprint("c", i)
			vers := map[uint64]bool{}
			for _, nd := range c.nodes {
				if nd.Membership().Ring().IsOwner(k, nd.ID(), 2) {
					vers[nd.Store().Version(k)] = true
				}
			}
			if len(vers) != 1 {
				return fmt.Sprintf("%s diverged: %v", k, vers)
			}
		}
		return ""
	})
}

// A replica that misses writes during a short outage (shorter than the dead
// timeout, so the ring never changes) is repaired by hinted handoff.
func TestHintedHandoffRepairsReplica(t *testing.T) {
	c := newCluster(t, 3, func(cfg *config.Config) {
		cfg.Cluster.DeadTimeout = config.Duration(30 * time.Second) // no topology change
		cfg.Cluster.SuspectTimeout = config.Duration(20 * time.Second)
		cfg.Cluster.RequestTimeout = config.Duration(300 * time.Millisecond)
	})
	c.kill("n3")
	cl := c.client("n1")
	r := c.nodes["n1"].Membership().Ring()
	var keys []string
	for i := 0; len(keys) < 20; i++ {
		k := fmt.Sprint("h", i)
		if r.IsOwner(k, "n3", 2) && r.Primary(k) != "n3" {
			keys = append(keys, k) // n3 is the replica, primary is up
			if err := cl.Set(k, []byte("v"), 0); err != nil {
				t.Fatal(err)
			}
		}
	}
	if c.nodes["n1"].Status().Replication["hints_pending"].(int)+c.nodes["n2"].Status().Replication["hints_pending"].(int) == 0 {
		t.Fatal("expected hints for the unreachable replica")
	}
	n3 := c.add("n3", nil)
	eventually(t, 10*time.Second, func() string {
		for _, k := range keys {
			if _, ok := n3.Store().Peek(k); !ok {
				return k + " not repaired on n3"
			}
		}
		return ""
	})
}

func TestHotKeyReplicaAllocation(t *testing.T) {
	c := newCluster(t, 3, func(cfg *config.Config) {
		cfg.Intelligence.Mode = "active"
		cfg.Intelligence.SampleRate = 1
		cfg.Intelligence.Window = config.Duration(200 * time.Millisecond)
		cfg.Intelligence.HotKeys.ThresholdOps = 200
	})
	r := c.any().Membership().Ring()
	key := ""
	for i := 0; ; i++ {
		if k := fmt.Sprint("product:", i); !r.IsOwner(k, "n1", 2) {
			key = k // n1 is neither primary nor replica
			break
		}
	}
	cl := c.client("n1")
	cl.Set(key, []byte("popular"), 0)
	stop := make(chan struct{})
	var reads atomic.Int64
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
				cl.Get(key)
				reads.Add(1)
			}
		}
	}()
	eventually(t, 10*time.Second, func() string {
		if got := c.copies(key); len(got) != 3 {
			return fmt.Sprintf("hot key on %v", got)
		}
		if c.nodes["n1"].Status().Counters["hot_local_reads"] == 0 {
			return "n1 not serving the hot key locally"
		}
		return ""
	})
	// writes to a hot key reach every copy
	if err := cl.Set(key, []byte("updated"), 0); err != nil {
		t.Fatal(err)
	}
	for id, nd := range c.nodes {
		if it, ok := nd.Store().Peek(key); !ok || string(it.Value) != "updated" {
			t.Fatalf("%s has stale hot copy", id)
		}
	}
	close(stop)
	// once traffic stops the extra copy is released
	eventually(t, 10*time.Second, func() string {
		if got := c.copies(key); len(got) != 2 {
			return fmt.Sprintf("after cooling key on %v", got)
		}
		return ""
	})
	t.Logf("reads during test: %d", reads.Load())
}

func TestPrewarmAndReadThrough(t *testing.T) {
	var originHits atomic.Int64
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originHits.Add(1)
		time.Sleep(5 * time.Millisecond) // a slow backing database
		key := strings.TrimPrefix(r.URL.Path, "/kv/")
		if strings.HasPrefix(key, "none") {
			http.NotFound(w, r)
			return
		}
		w.Write([]byte("db:" + key))
	}))
	defer origin.Close()
	c := newCluster(t, 3, func(cfg *config.Config) {
		cfg.Origin.URL = origin.URL + "/kv/{key}"
		cfg.Intelligence.Mode = "active"
		cfg.Intelligence.SampleRate = 1
		cfg.Intelligence.Prewarm.Enabled = true
		cfg.Intelligence.Prewarm.MinConfidence = 0.6
	})
	cl := c.client("n1")
	// read-through
	if v, err := cl.Get("user:1"); err != nil || string(v) != "db:user:1" {
		t.Fatalf("read-through %q %v", v, err)
	}
	if _, err := cl.Get("none"); !errors.Is(err, client.ErrNil) {
		t.Fatalf("origin 404 should be a miss: %v", err)
	}
	// learn "profile:i is always followed by orders:i" on a few keys
	for round := 0; round < 4; round++ {
		for i := 0; i < 5; i++ {
			cl.Get(fmt.Sprint("profile:", i))
			cl.Get(fmt.Sprint("orders:", i))
		}
	}
	time.Sleep(1200 * time.Millisecond) // past the prefetch de-duplication window
	// now a never-seen pair: the model cannot know orders:99 -> no prefetch,
	// but for learned keys the successor is prefetched before it is asked for.
	for _, nd := range c.nodes {
		for i := 0; i < 5; i++ {
			nd.Store().Remove(fmt.Sprint("orders:", i))
		}
	}
	for i := 0; i < 5; i++ {
		cl.Get(fmt.Sprint("profile:", i))
	}
	eventually(t, 5*time.Second, func() string {
		var loaded uint64
		for _, nd := range c.nodes {
			loaded += nd.Status().Counters["prefetch_loaded"]
		}
		if loaded == 0 {
			return "nothing prefetched"
		}
		return ""
	})
	time.Sleep(200 * time.Millisecond)
	before := originHits.Load()
	for i := 0; i < 5; i++ {
		cl.Get(fmt.Sprint("orders:", i))
	}
	if after := originHits.Load(); after != before {
		t.Logf("note: %d of 5 successor reads still went to origin", after-before)
	}
	var hits uint64
	for _, nd := range c.nodes {
		hits += nd.Status().Counters["prefetch_hits"]
	}
	if hits == 0 {
		t.Fatal("no prefetched key was subsequently hit")
	}
}

// Requests for a key whose primary is down (but not yet declared dead) get
// TRYAGAIN for writes and fall back to the replica for reads.
func TestUnreachablePrimaryBehaviour(t *testing.T) {
	c := newCluster(t, 3, func(cfg *config.Config) {
		cfg.Cluster.SuspectTimeout = config.Duration(20 * time.Second)
		cfg.Cluster.DeadTimeout = config.Duration(30 * time.Second)
		cfg.Cluster.RequestTimeout = config.Duration(300 * time.Millisecond)
		cfg.Cluster.ReadPolicy = "primary"
	})
	r := c.any().Membership().Ring()
	key := ""
	for i := 0; ; i++ {
		k := fmt.Sprint("x", i)
		if o := r.Owners(k, 2); o[0] == "n3" && o[1] == "n2" {
			key = k
			break
		}
	}
	cl := c.client("n1")
	if err := cl.Set(key, []byte("v"), 0); err != nil {
		t.Fatal(err)
	}
	c.kill("n3")
	if v, err := cl.Get(key); err != nil || string(v) != "v" {
		t.Fatalf("read did not fall back to replica: %q %v", v, err)
	}
	err := cl.Set(key, []byte("w"), 0)
	if err == nil || !strings.HasPrefix(err.Error(), "TRYAGAIN") {
		t.Fatalf("expected TRYAGAIN, got %v", err)
	}
}

func TestClusterClientRoutesToPrimary(t *testing.T) {
	c := newCluster(t, 3, nil)
	cc, err := client.NewCluster(fmt.Sprintf("127.0.0.1:%d", c.specs["n1"].clientPort))
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	for i := 0; i < 100; i++ {
		if err := cc.Set(fmt.Sprint("cc", i), []byte("v"), 0); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 100; i++ {
		if v, err := cc.Get(fmt.Sprint("cc", i)); err != nil || string(v) != "v" {
			t.Fatal(err)
		}
	}
	var fwd uint64
	for _, nd := range c.nodes {
		fwd += nd.Status().Counters["forwarded"]
	}
	if fwd != 0 {
		t.Fatalf("cluster client caused %d forwards", fwd)
	}
}
