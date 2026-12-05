// Package config loads and validates a node's YAML configuration.
package config

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// ByteSize parses human sizes such as "256MB", "1GiB", "512k" or plain bytes.
type ByteSize int64

func (b *ByteSize) UnmarshalYAML(n *yaml.Node) error {
	v, err := ParseByteSize(n.Value)
	if err != nil {
		return err
	}
	*b = ByteSize(v)
	return nil
}

func ParseByteSize(s string) (int64, error) {
	s = strings.TrimSpace(strings.ToUpper(s))
	if s == "" || s == "0" {
		return 0, nil
	}
	mult := int64(1)
	for _, u := range []struct {
		suf string
		m   int64
	}{{"GIB", 1 << 30}, {"MIB", 1 << 20}, {"KIB", 1 << 10}, {"GB", 1 << 30}, {"MB", 1 << 20}, {"KB", 1 << 10}, {"G", 1 << 30}, {"M", 1 << 20}, {"K", 1 << 10}, {"B", 1}} {
		if strings.HasSuffix(s, u.suf) {
			mult = u.m
			s = strings.TrimSpace(strings.TrimSuffix(s, u.suf))
			break
		}
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || f < 0 {
		return 0, fmt.Errorf("invalid size %q", s)
	}
	return int64(f * float64(mult)), nil
}

// Duration accepts Go duration strings ("500ms", "2s").
type Duration time.Duration

func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	v, err := time.ParseDuration(n.Value)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", n.Value, err)
	}
	*d = Duration(v)
	return nil
}

func (d Duration) D() time.Duration { return time.Duration(d) }

type Config struct {
	Node         NodeConfig         `yaml:"node"`
	Network      NetworkConfig      `yaml:"network"`
	Cluster      ClusterConfig      `yaml:"cluster"`
	Cache        CacheConfig        `yaml:"cache"`
	Persistence  PersistenceConfig  `yaml:"persistence"`
	Intelligence IntelligenceConfig `yaml:"intelligence"`
	Origin       OriginConfig       `yaml:"origin"`
	Log          LogConfig          `yaml:"log"`
}

type NodeConfig struct {
	ID      string `yaml:"id"`
	DataDir string `yaml:"data_dir"`
	// Role: "active" nodes own data; "standby" nodes join the cluster but own
	// nothing until the autoscaler (or an operator) activates them.
	Role        string  `yaml:"role"`
	CostPerHour float64 `yaml:"cost_per_hour"`
}

type NetworkConfig struct {
	// BindAddr is the local interface to listen on (0.0.0.0 = all).
	BindAddr string `yaml:"bind_addr"`
	// AdvertiseAddr is the IP/hostname other nodes and clients use to reach
	// this node. Required for multi-PC clusters (must not be 0.0.0.0).
	AdvertiseAddr string   `yaml:"advertise_addr"`
	ClientPort    int      `yaml:"client_port"`
	ClusterPort   int      `yaml:"cluster_port"`
	HTTPPort      int      `yaml:"http_port"`
	MaxClients    int      `yaml:"max_clients"`
	IdleTimeout   Duration `yaml:"idle_timeout"`
}

type ClusterConfig struct {
	// Seeds are cluster_port addresses (host:port) of nodes to join through.
	Seeds             []string `yaml:"seeds"`
	VirtualNodes      int      `yaml:"virtual_nodes"`
	ReplicationFactor int      `yaml:"replication_factor"`
	// ReplicationMode: "sync" (ack after replicas confirm) or "async".
	ReplicationMode string `yaml:"replication_mode"`
	// ReadPolicy: "primary" (strong per-key reads) or "any" (read local
	// replica when available; lower latency, may be briefly stale).
	ReadPolicy        string   `yaml:"read_policy"`
	HeartbeatInterval Duration `yaml:"heartbeat_interval"`
	SuspectTimeout    Duration `yaml:"suspect_timeout"`
	DeadTimeout       Duration `yaml:"dead_timeout"`
	RequestTimeout    Duration `yaml:"request_timeout"`
	PeerPoolSize      int      `yaml:"peer_pool_size"`
	RebalanceBatch    int      `yaml:"rebalance_batch"`
}

type CacheConfig struct {
	MaxMemory      ByteSize `yaml:"max_memory"`
	MaxKeys        int64    `yaml:"max_keys"`
	EvictionPolicy string   `yaml:"eviction_policy"`
	Shards         int      `yaml:"shards"`
	MaxKeySize     ByteSize `yaml:"max_key_size"`
	MaxValueSize   ByteSize `yaml:"max_value_size"`
}

type PersistenceConfig struct {
	Enabled          bool     `yaml:"enabled"`
	Fsync            string   `yaml:"fsync"`
	SnapshotInterval Duration `yaml:"snapshot_interval"`
	SnapshotWALSize  ByteSize `yaml:"snapshot_wal_size"`
}

type IntelligenceConfig struct {
	// Mode: "off" (no instrumentation), "monitor" (observe and recommend,
	// take no action) or "active" (observe and act).
	Mode       string   `yaml:"mode"`
	SampleRate float64  `yaml:"sample_rate"`
	Window     Duration `yaml:"window"`

	HotKeys     HotKeyConfig      `yaml:"hot_keys"`
	Prewarm     PrewarmConfig     `yaml:"prewarm"`
	AdaptiveTTL AdaptiveTTLConfig `yaml:"adaptive_ttl"`
	Autoscale   AutoscaleConfig   `yaml:"autoscale"`
}

type HotKeyConfig struct {
	// ThresholdOps: cluster-wide reads/sec at which a key is considered hot.
	ThresholdOps float64 `yaml:"threshold_ops"`
	TopK         int     `yaml:"top_k"`
	MaxHot       int     `yaml:"max_hot"`
	// ExtraReplication replicates hot keys to every active node so any node
	// can serve them locally.
	ExtraReplication bool `yaml:"extra_replication"`
}

type PrewarmConfig struct {
	Enabled bool `yaml:"enabled"`
	// MinConfidence: P(next=B | current=A) needed to prefetch B.
	MinConfidence float64 `yaml:"min_confidence"`
	MaxInflight   int     `yaml:"max_inflight"`
}

type AdaptiveTTLConfig struct {
	Enabled bool `yaml:"enabled"`
	// RefreshAhead: hot keys with a TTL are re-fetched from the origin before
	// they expire (requires origin.url).
	RefreshAhead bool `yaml:"refresh_ahead"`
	// ColdTTL is assigned to keys without a TTL that have been idle for
	// IdleAfter while memory use is above MemoryPressure (0..1).
	ColdTTL        Duration `yaml:"cold_ttl"`
	IdleAfter      Duration `yaml:"idle_after"`
	MemoryPressure float64  `yaml:"memory_pressure"`
}

type AutoscaleConfig struct {
	Enabled bool `yaml:"enabled"`
	// TargetOpsPerNode is the comfortable load of one node.
	TargetOpsPerNode float64  `yaml:"target_ops_per_node"`
	HighWatermark    float64  `yaml:"high_watermark"`
	LowWatermark     float64  `yaml:"low_watermark"`
	MemoryHigh       float64  `yaml:"memory_high"`
	Horizon          Duration `yaml:"horizon"`
	Cooldown         Duration `yaml:"cooldown"`
	MinNodes         int      `yaml:"min_nodes"`
	MaxNodes         int      `yaml:"max_nodes"`
	// Optional shell hooks for real infrastructure provisioning.
	ScaleOutCommand string `yaml:"scale_out_command"`
	ScaleInCommand  string `yaml:"scale_in_command"`
}

type OriginConfig struct {
	// URL template for read-through on miss, e.g. http://10.0.0.5:7300/kv/{key}.
	// Empty disables read-through (pure cache).
	URL     string   `yaml:"url"`
	Timeout Duration `yaml:"timeout"`
	TTL     Duration `yaml:"ttl"`
}

type LogConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

// Default returns a configuration suitable for a single local node.
func Default() Config {
	return Config{
		Node:    NodeConfig{ID: "", DataDir: "./data", Role: "active", CostPerHour: 0.10},
		Network: NetworkConfig{BindAddr: "0.0.0.0", ClientPort: 7001, ClusterPort: 7101, HTTPPort: 7201, MaxClients: 10000, IdleTimeout: Duration(5 * time.Minute)},
		Cluster: ClusterConfig{VirtualNodes: 128, ReplicationFactor: 2, ReplicationMode: "sync", ReadPolicy: "primary",
			HeartbeatInterval: Duration(500 * time.Millisecond), SuspectTimeout: Duration(2 * time.Second),
			DeadTimeout: Duration(5 * time.Second), RequestTimeout: Duration(2 * time.Second), PeerPoolSize: 32, RebalanceBatch: 256},
		Cache:       CacheConfig{MaxMemory: 256 << 20, EvictionPolicy: "lru", Shards: 64, MaxKeySize: 4096, MaxValueSize: 8 << 20},
		Persistence: PersistenceConfig{Enabled: true, Fsync: "everysec", SnapshotInterval: Duration(5 * time.Minute), SnapshotWALSize: 64 << 20},
		Intelligence: IntelligenceConfig{
			Mode: "off", SampleRate: 0.25, Window: Duration(time.Second),
			HotKeys: HotKeyConfig{ThresholdOps: 1000, TopK: 64, MaxHot: 32, ExtraReplication: true},
			// Prewarming is opt-in: it works (most prefetched keys are later
			// read) but showed no end-to-end gain in our benchmark; see docs/BENCHMARKS.md.
			Prewarm:     PrewarmConfig{Enabled: false, MinConfidence: 0.5, MaxInflight: 64},
			AdaptiveTTL: AdaptiveTTLConfig{Enabled: true, RefreshAhead: true, ColdTTL: Duration(10 * time.Minute), IdleAfter: Duration(5 * time.Minute), MemoryPressure: 0.85},
			Autoscale: AutoscaleConfig{Enabled: true, TargetOpsPerNode: 20000, HighWatermark: 0.8, LowWatermark: 0.3, MemoryHigh: 0.85,
				Horizon: Duration(30 * time.Second), Cooldown: Duration(60 * time.Second), MinNodes: 1, MaxNodes: 16},
		},
		Origin: OriginConfig{Timeout: Duration(500 * time.Millisecond), TTL: Duration(0)},
		Log:    LogConfig{Level: "info", Format: "text"},
	}
}

// Load reads path (if non-empty) over the defaults and validates the result.
func Load(path string) (Config, error) {
	cfg := Default()
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return cfg, err
		}
		dec := yaml.NewDecoder(strings.NewReader(string(data)))
		dec.KnownFields(true)
		if err := dec.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
			return cfg, fmt.Errorf("%s: %w", path, err)
		}
	}
	return cfg, nil
}

// Finalize fills derived defaults and validates. Call after applying flag
// overrides.
func (c *Config) Finalize() error {
	if c.Node.ID == "" {
		h, _ := os.Hostname()
		c.Node.ID = fmt.Sprintf("%s-%d", strings.ToLower(h), c.Network.ClientPort)
	}
	if c.Node.Role == "" {
		c.Node.Role = "active"
	}
	if c.Node.Role != "active" && c.Node.Role != "standby" {
		return fmt.Errorf("node.role must be active or standby, got %q", c.Node.Role)
	}
	if c.Network.AdvertiseAddr == "" {
		if c.Network.BindAddr != "" && c.Network.BindAddr != "0.0.0.0" && c.Network.BindAddr != "::" {
			c.Network.AdvertiseAddr = c.Network.BindAddr
		} else {
			c.Network.AdvertiseAddr = DetectLANAddr()
		}
	}
	if ip := net.ParseIP(c.Network.AdvertiseAddr); ip != nil && ip.IsUnspecified() {
		return errors.New("network.advertise_addr must be a reachable address, not 0.0.0.0")
	}
	for _, p := range []struct {
		name string
		v    int
	}{{"client_port", c.Network.ClientPort}, {"cluster_port", c.Network.ClusterPort}, {"http_port", c.Network.HTTPPort}} {
		if p.v < 0 || p.v > 65535 {
			return fmt.Errorf("network.%s out of range: %d", p.name, p.v)
		}
	}
	if c.Cluster.ReplicationFactor < 1 {
		c.Cluster.ReplicationFactor = 1
	}
	switch c.Cluster.ReplicationMode {
	case "sync", "async":
	default:
		return fmt.Errorf("cluster.replication_mode must be sync or async")
	}
	switch c.Cluster.ReadPolicy {
	case "primary", "any":
	default:
		return fmt.Errorf("cluster.read_policy must be primary or any")
	}
	if c.Cluster.DeadTimeout.D() <= c.Cluster.SuspectTimeout.D() {
		return errors.New("cluster.dead_timeout must exceed cluster.suspect_timeout")
	}
	if c.Cluster.HeartbeatInterval.D() <= 0 || c.Cluster.SuspectTimeout.D() < 2*c.Cluster.HeartbeatInterval.D() {
		return errors.New("cluster.suspect_timeout must be at least 2x heartbeat_interval")
	}
	switch c.Cache.EvictionPolicy {
	case "lru", "lfu", "adaptive":
	default:
		return fmt.Errorf("cache.eviction_policy must be lru, lfu or adaptive")
	}
	switch c.Intelligence.Mode {
	case "off", "monitor", "active":
	default:
		return fmt.Errorf("intelligence.mode must be off, monitor or active")
	}
	if c.Intelligence.SampleRate <= 0 || c.Intelligence.SampleRate > 1 {
		return fmt.Errorf("intelligence.sample_rate must be in (0,1]")
	}
	if c.Intelligence.Window.D() < 100*time.Millisecond {
		return fmt.Errorf("intelligence.window must be >= 100ms")
	}
	if c.Node.DataDir == "" {
		c.Node.DataDir = "./data/" + c.Node.ID
	}
	return nil
}

// Addr helpers.
func (c *Config) ClientListen() string {
	return net.JoinHostPort(c.Network.BindAddr, strconv.Itoa(c.Network.ClientPort))
}
func (c *Config) ClusterListen() string {
	return net.JoinHostPort(c.Network.BindAddr, strconv.Itoa(c.Network.ClusterPort))
}
func (c *Config) HTTPListen() string {
	return net.JoinHostPort(c.Network.BindAddr, strconv.Itoa(c.Network.HTTPPort))
}

// DetectLANAddr picks the first non-loopback IPv4 address, falling back to
// 127.0.0.1. It uses a UDP "dial" (no packets are sent) to find the
// interface the OS would route LAN traffic through.
func DetectLANAddr() string {
	if conn, err := net.Dial("udp4", "192.0.2.1:9"); err == nil {
		defer conn.Close()
		if a, ok := conn.LocalAddr().(*net.UDPAddr); ok && !a.IP.IsLoopback() {
			return a.IP.String()
		}
	}
	addrs, _ := net.InterfaceAddrs()
	for _, a := range addrs {
		if ipn, ok := a.(*net.IPNet); ok && ipn.IP.To4() != nil && !ipn.IP.IsLoopback() {
			return ipn.IP.String()
		}
	}
	return "127.0.0.1"
}
