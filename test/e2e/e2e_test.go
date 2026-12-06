// Package e2e runs CachePilot as separate OS processes (the real binary,
// separate ports and data directories) and exercises the cluster through
// the network, including hard process kills.
//
// These are multi-PROCESS tests on one machine. The multi-PC procedure is
// documented in docs/TESTING.md. Skipped with -short.
package e2e

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/adityas27/distributed_kv/pkg/client"
)

var binary string

func TestMain(m *testing.M) {
	flag.Parse()
	if testing.Short() {
		os.Exit(m.Run())
	}
	dir, err := os.MkdirTemp("", "cachepilot-e2e")
	if err != nil {
		panic(err)
	}
	binary = filepath.Join(dir, "cachepilot")
	if runtime.GOOS == "windows" {
		binary += ".exe"
	}
	build := exec.Command("go", "build", "-o", binary, "../../cmd/cachepilot")
	build.Stdout, build.Stderr = os.Stdout, os.Stderr
	if err := build.Run(); err != nil {
		fmt.Println("building cachepilot failed:", err)
		os.Exit(1)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

type proc struct {
	id                  string
	client, clus, httpP int
	dir                 string
	cmd                 *exec.Cmd
	log                 *os.File
}

func freePort(t *testing.T) int {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

type cluster struct {
	t     *testing.T
	procs map[string]*proc
	seeds []string
	extra []string
}

func newCluster(t *testing.T, n int, extra ...string) *cluster {
	if testing.Short() {
		t.Skip("multi-process test skipped in -short mode")
	}
	c := &cluster{t: t, procs: map[string]*proc{}, extra: extra}
	for i := 1; i <= n; i++ {
		id := fmt.Sprintf("p%d", i)
		c.procs[id] = &proc{id: id, client: freePort(t), clus: freePort(t), httpP: freePort(t), dir: t.TempDir()}
		c.seeds = append(c.seeds, fmt.Sprintf("127.0.0.1:%d", c.procs[id].clus))
	}
	for i := 1; i <= n; i++ {
		c.start(fmt.Sprintf("p%d", i))
	}
	t.Cleanup(func() {
		for _, p := range c.procs {
			c.kill(p.id)
		}
	})
	c.waitRing(n)
	return c
}

func (c *cluster) start(id string, extra ...string) {
	p := c.procs[id]
	args := []string{"--id", id, "--data-dir", p.dir, "--bind", "127.0.0.1", "--advertise", "127.0.0.1",
		"--client-port", fmt.Sprint(p.client), "--cluster-port", fmt.Sprint(p.clus), "--http-port", fmt.Sprint(p.httpP),
		"--seeds", strings.Join(c.seeds, ",")}
	args = append(args, c.extra...)
	args = append(args, extra...)
	p.cmd = exec.Command(binary, args...)
	lf, _ := os.Create(filepath.Join(p.dir, fmt.Sprintf("%s-%d.log", id, time.Now().UnixNano())))
	p.log = lf
	p.cmd.Stdout, p.cmd.Stderr = lf, lf
	if err := p.cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if client.New(c.addr(id)).Ping() == nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("%s did not start", id)
}

// kill terminates the process abruptly (SIGKILL / TerminateProcess).
func (c *cluster) kill(id string) {
	p := c.procs[id]
	if p.cmd != nil && p.cmd.Process != nil {
		_ = p.cmd.Process.Kill()
		_, _ = p.cmd.Process.Wait()
		p.cmd = nil
	}
	if p.log != nil {
		p.log.Close()
		p.log = nil
	}
}

func (c *cluster) addr(id string) string { return fmt.Sprintf("127.0.0.1:%d", c.procs[id].client) }

func (c *cluster) running() []string {
	var out []string
	for id, p := range c.procs {
		if p.cmd != nil {
			out = append(out, id)
		}
	}
	return out
}

func (c *cluster) waitRing(n int) {
	c.t.Helper()
	eventually(c.t, 20*time.Second, func() string {
		for _, id := range c.running() {
			var h struct{ Ring []string }
			if err := getJSON(fmt.Sprintf("http://127.0.0.1:%d/health", c.procs[id].httpP), &h); err != nil {
				return err.Error()
			}
			if len(h.Ring) != n {
				return fmt.Sprintf("%s ring %v, want %d nodes", id, h.Ring, n)
			}
		}
		return ""
	})
}

func getJSON(url string, out any) error {
	resp, err := (&http.Client{Timeout: 2 * time.Second}).Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return jsonUnmarshal(b, out)
}

func eventually(t *testing.T, d time.Duration, cond func() string) {
	t.Helper()
	deadline := time.Now().Add(d)
	msg := ""
	for time.Now().Before(deadline) {
		if msg = cond(); msg == "" {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("not met within %v: %s", d, msg)
}

func dbsize(t *testing.T, addr string) int64 {
	v, err := client.New(addr).DoStrings("DBSIZE")
	if err != nil {
		t.Fatal(err)
	}
	return v.Int
}

func TestProcessClusterReplicationAndFailover(t *testing.T) {
	c := newCluster(t, 3)
	cl := client.New(c.addr("p1"))
	const N = 500
	for i := 0; i < N; i++ {
		if err := cl.Set(fmt.Sprint("k", i), []byte(fmt.Sprint("v", i)), 0); err != nil {
			t.Fatal(err)
		}
	}
	total := dbsize(t, c.addr("p1")) + dbsize(t, c.addr("p2")) + dbsize(t, c.addr("p3"))
	if total != 2*N {
		t.Fatalf("expected %d copies (RF=2), found %d", 2*N, total)
	}

	c.kill("p2") // hard kill of a whole process
	c.waitRing(2)
	for _, id := range []string{"p1", "p3"} {
		cl := client.New(c.addr(id))
		for i := 0; i < N; i++ {
			v, err := cl.Get(fmt.Sprint("k", i))
			if err != nil || string(v) != fmt.Sprint("v", i) {
				t.Fatalf("after failover %s: k%d = %q %v", id, i, v, err)
			}
		}
	}
	eventually(t, 10*time.Second, func() string {
		if n := dbsize(t, c.addr("p1")) + dbsize(t, c.addr("p3")); n != 2*N {
			return fmt.Sprintf("re-replication: %d copies", n)
		}
		return ""
	})

	// change data while p2 is down, then restart it from its WAL
	cl = client.New(c.addr("p3"))
	for i := 0; i < 50; i++ {
		cl.Set(fmt.Sprint("k", i), []byte("new"), 0)
		cl.Del(fmt.Sprint("k", 400+i))
	}
	c.start("p2")
	c.waitRing(3)
	eventually(t, 15*time.Second, func() string {
		cl2 := client.New(c.addr("p2"))
		for i := 0; i < 50; i++ {
			if v, _ := cl2.Get(fmt.Sprint("k", i)); string(v) != "new" {
				return fmt.Sprintf("k%d = %q via p2", i, v)
			}
			if _, err := cl2.Get(fmt.Sprint("k", 400+i)); !errors.Is(err, client.ErrNil) {
				return fmt.Sprintf("deleted k%d visible via p2", 400+i)
			}
		}
		total := dbsize(t, c.addr("p1")) + dbsize(t, c.addr("p2")) + dbsize(t, c.addr("p3"))
		if total != 2*(N-50) {
			return fmt.Sprintf("%d copies after rejoin, want %d", total, 2*(N-50))
		}
		return ""
	})
}

func TestProcessCrashRecoveryFromWAL(t *testing.T) {
	c := newCluster(t, 1, "--no-handoff")
	cl := client.New(c.addr("p1"))
	for i := 0; i < 2000; i++ {
		if err := cl.Set(fmt.Sprint("d", i), []byte(fmt.Sprint(i)), 0); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 100; i++ {
		cl.Del(fmt.Sprint("d", i))
	}
	cl.Close()
	c.kill("p1") // no graceful shutdown, no final snapshot
	c.start("p1")
	cl = client.New(c.addr("p1"))
	if n := dbsize(t, c.addr("p1")); n != 1900 {
		t.Fatalf("recovered %d keys, want 1900", n)
	}
	if v, _ := cl.Get("d1999"); string(v) != "1999" {
		t.Fatalf("d1999 = %q", v)
	}
	if _, err := cl.Get("d5"); !errors.Is(err, client.ErrNil) {
		t.Fatal("deleted key recovered")
	}
}

func TestProcessJoinAndGracefulLeave(t *testing.T) {
	c := newCluster(t, 3)
	cl := client.New(c.addr("p1"))
	const N = 600
	for i := 0; i < N; i++ {
		cl.Set(fmt.Sprint("k", i), []byte("v"), 0)
	}
	// a 4th process joins through the seeds
	c.procs["p4"] = &proc{id: "p4", client: freePort(t), clus: freePort(t), httpP: freePort(t), dir: t.TempDir()}
	c.start("p4")
	c.waitRing(4)
	eventually(t, 15*time.Second, func() string {
		n4 := dbsize(t, c.addr("p4"))
		total := n4
		for _, id := range []string{"p1", "p2", "p3"} {
			total += dbsize(t, c.addr(id))
		}
		if n4 < N/4 || total != 2*N {
			return fmt.Sprintf("p4 holds %d, total copies %d", n4, total)
		}
		return ""
	})
	// graceful departure of p1 via the admin API
	resp, err := http.Post(fmt.Sprintf("http://127.0.0.1:%d/api/admin/leave", c.procs["p1"].httpP), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	eventually(t, 15*time.Second, func() string {
		if c.procs["p1"].cmd.ProcessState == nil {
			if err := client.New(c.addr("p1")).Ping(); err == nil {
				return "p1 still running"
			}
		}
		return ""
	})
	c.kill("p1")
	c.waitRing(3)
	cl = client.New(c.addr("p2"))
	for i := 0; i < N; i++ {
		if _, err := cl.Get(fmt.Sprint("k", i)); err != nil {
			t.Fatalf("k%d lost after graceful leave: %v", i, err)
		}
	}
}
