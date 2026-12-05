package node

import (
	"bufio"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"testing"

	"github.com/adityas27/distributed_kv/internal/config"
	"github.com/adityas27/distributed_kv/internal/protocol"
	"github.com/adityas27/distributed_kv/internal/server"
)

// A write whose WAL append fails must not be acknowledged as OK.
func TestWALFailureIsNotAcknowledged(t *testing.T) {
	cfg := config.Default()
	cfg.Node.ID = "solo"
	cfg.Node.DataDir = t.TempDir()
	cfg.Network.BindAddr, cfg.Network.AdvertiseAddr = "127.0.0.1", "127.0.0.1"
	cfg.Network.ClientPort, cfg.Network.ClusterPort, cfg.Network.HTTPPort = 0, 0, 0
	cfg.Cluster.ReplicationFactor = 1
	if err := cfg.Finalize(); err != nil {
		t.Fatal(err)
	}
	n, err := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	n.Start()
	defer n.Kill()
	set := [][]byte{[]byte("SET"), []byte("k"), []byte("v")}
	if v := n.execLocal(set); v.Type != protocol.TypeSimple {
		t.Fatalf("healthy write: %v", v)
	}
	_ = n.persist.Close(false) // simulate the disk going away
	if v := n.execLocal(set); v.Type != protocol.TypeError || !strings.Contains(string(v.Str), "persistence") {
		t.Fatalf("write after WAL failure acknowledged: %v", v)
	}
	if v := n.execLocal([][]byte{[]byte("DEL"), []byte("k")}); v.Type != protocol.TypeError {
		t.Fatalf("delete after WAL failure acknowledged: %v", v)
	}
	if n.Status().Counters["wal_errors"] == 0 {
		t.Fatal("wal_errors not counted")
	}
}

// nopWriter discards replies in benchmarks.
type nopWriter struct{}

func (nopWriter) Write(p []byte) (int, error) { return len(p), nil }

// BenchmarkRequestPath measures the in-process cost of serving GET/SET
// (routing, engine, metrics, intelligence sampling) with no network, for
// each intelligence mode. This isolates the overhead the intelligence layer
// adds to the hot path, which end-to-end benchmarks on a laptop cannot
// resolve below their run-to-run noise.
func BenchmarkRequestPath(b *testing.B) {
	for _, mode := range []string{"off", "monitor", "active"} {
		b.Run("intel="+mode, func(b *testing.B) {
			cfg := config.Default()
			cfg.Node.ID = "solo"
			cfg.Node.DataDir = b.TempDir()
			cfg.Network.BindAddr, cfg.Network.AdvertiseAddr = "127.0.0.1", "127.0.0.1"
			cfg.Network.ClientPort, cfg.Network.ClusterPort, cfg.Network.HTTPPort = 0, 0, 0
			cfg.Cluster.ReplicationFactor = 1
			cfg.Persistence.Enabled = false
			cfg.Intelligence.Mode = mode
			if err := cfg.Finalize(); err != nil {
				b.Fatal(err)
			}
			n, err := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if err != nil {
				b.Fatal(err)
			}
			n.Start()
			defer n.Kill()
			keys := make([][]byte, 10000)
			for i := range keys {
				keys[i] = []byte("key:" + strconv.Itoa(i))
				n.execLocal([][]byte{[]byte("SET"), keys[i], []byte("value-0123456789")})
			}
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				w := protocol.NewWriter(bufio.NewWriter(nopWriter{}))
				s := &server.Session{}
				i := 0
				for pb.Next() {
					k := keys[i%len(keys)]
					if i%10 == 0 {
						n.handleClient(s, [][]byte{[]byte("SET"), k, []byte("value-0123456789")}, w)
					} else {
						n.handleClient(s, [][]byte{[]byte("GET"), k}, w)
					}
					i++
				}
				w.Flush()
			})
		})
	}
}
