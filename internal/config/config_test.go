package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseByteSize(t *testing.T) {
	for in, want := range map[string]int64{"0": 0, "512": 512, "1k": 1024, "256MB": 256 << 20, "1.5GiB": 3 << 29, " 2 kb ": 2048} {
		got, err := ParseByteSize(in)
		if err != nil || got != want {
			t.Errorf("%q: got %d %v want %d", in, got, err, want)
		}
	}
	if _, err := ParseByteSize("lots"); err == nil {
		t.Error("expected error")
	}
}

func TestLoadShippedConfigs(t *testing.T) {
	files, _ := filepath.Glob("../../configs/*.yaml")
	if len(files) < 3 {
		t.Fatalf("expected at least 3 shipped configs, found %v", files)
	}
	for _, f := range files {
		c, err := Load(f)
		if err != nil {
			t.Errorf("%s: %v", f, err)
			continue
		}
		if err := c.Finalize(); err != nil {
			t.Errorf("%s: %v", f, err)
		}
	}
}

func TestLoadOverridesDefaults(t *testing.T) {
	p := filepath.Join(t.TempDir(), "n.yaml")
	os.WriteFile(p, []byte(`
node: {id: n1, data_dir: /tmp/x}
network: {advertise_addr: 10.0.0.5, client_port: 9001}
cluster:
  seeds: ["10.0.0.6:7101"]
  heartbeat_interval: 250ms
  suspect_timeout: 1s
  dead_timeout: 3s
cache: {max_memory: 1GB, eviction_policy: adaptive}
intelligence: {mode: active}
`), 0o644)
	c, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Finalize(); err != nil {
		t.Fatal(err)
	}
	if c.Node.ID != "n1" || c.Network.ClientPort != 9001 || c.Network.ClusterPort != 7101 ||
		c.Cache.MaxMemory != 1<<30 || c.Cluster.HeartbeatInterval.D() != 250*time.Millisecond ||
		c.Cluster.Seeds[0] != "10.0.0.6:7101" || c.Intelligence.Mode != "active" {
		t.Fatalf("unexpected config %+v", c)
	}
	if c.ClientListen() != "0.0.0.0:9001" {
		t.Fatalf("listen %s", c.ClientListen())
	}
}

func TestValidation(t *testing.T) {
	cases := map[string]string{
		"unknown field":    "nodee: {id: x}",
		"bad policy":       "cache: {eviction_policy: random}",
		"bad mode":         "intelligence: {mode: turbo}",
		"bad replication":  "cluster: {replication_mode: maybe}",
		"timeouts":         "cluster: {suspect_timeout: 5s, dead_timeout: 2s}",
		"unspecified addr": "network: {advertise_addr: 0.0.0.0}",
		"bad role":         "node: {role: leader}",
		"bad duration":     "cluster: {heartbeat_interval: soon}",
	}
	for name, y := range cases {
		p := filepath.Join(t.TempDir(), "c.yaml")
		os.WriteFile(p, []byte(y), 0o644)
		c, err := Load(p)
		if err == nil {
			err = c.Finalize()
		}
		if err == nil {
			t.Errorf("%s: expected an error", name)
		} else if strings.Contains(err.Error(), "panic") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestFinalizeDefaults(t *testing.T) {
	c := Default()
	c.Network.AdvertiseAddr = "127.0.0.1"
	if err := c.Finalize(); err != nil {
		t.Fatal(err)
	}
	if c.Node.ID == "" || c.Node.DataDir == "" {
		t.Fatal("defaults not filled")
	}
}
