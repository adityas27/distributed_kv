# Configuration

A node reads one YAML file (`--config`). Every field is optional; unspecified
fields take the defaults below. Unknown fields are rejected, so typos fail
fast. Command-line flags override the file, which lets you reuse one file on
several PCs.

## Command-line flags (`cachepilot`)

| Flag | Overrides | Example |
|---|---|---|
| `--config` | – | `--config configs/node1.yaml` |
| `--id` | `node.id` | `--id node2` |
| `--data-dir` | `node.data_dir` | `--data-dir D:\cachepilot\data` |
| `--role` | `node.role` | `--role standby` |
| `--bind` | `network.bind_addr` | `--bind 0.0.0.0` |
| `--advertise` | `network.advertise_addr` | `--advertise 192.168.1.102` |
| `--client-port`, `--cluster-port`, `--http-port` | `network.*_port` | `--client-port 7001` |
| `--seeds` | `cluster.seeds` | `--seeds 192.168.1.101:7101,192.168.1.102:7101` |
| `--intelligence` | `intelligence.mode` | `--intelligence active` |
| `--eviction` | `cache.eviction_policy` | `--eviction adaptive` |
| `--max-memory` | `cache.max_memory` | `--max-memory 1GB` |
| `--no-persistence` | `persistence.enabled=false` | |
| `--origin` | `origin.url` | `--origin http://10.0.0.9:7300/kv/{key}` |
| `--no-handoff` | – | on Ctrl+C, stop without handing data to other nodes |
| `--log-level` | `log.level` | `--log-level debug` |

## Reference

```yaml
node:
  id: node1                 # unique per cluster; default <hostname>-<client_port>
  data_dir: ./data/node1    # WAL + snapshots; default ./data/<id>
  role: active              # active | standby (joins, owns no data until activated)
  cost_per_hour: 0.10       # used by the cost-aware autoscaler

network:
  bind_addr: 0.0.0.0        # interface to listen on
  advertise_addr: ""        # address others use to reach this node.
                            # default: bind_addr if specific, else auto-detected LAN IPv4
  client_port: 7001         # RESP clients
  cluster_port: 7101        # node-to-node traffic
  http_port: 7201           # dashboard / API / metrics
  max_clients: 10000
  idle_timeout: 5m          # close idle client connections

cluster:
  seeds: []                 # cluster_port addresses of nodes to join through
  virtual_nodes: 128        # ring points per node (balance vs. memory)
  replication_factor: 2     # total copies of each key
  replication_mode: sync    # sync: ack after replicas confirm (bounded by request_timeout)
                            # async: ack immediately, replicate in background
  read_policy: primary      # primary: reads go to the primary (read-your-writes)
                            # any: an owner replica may answer locally (faster, may be stale)
  heartbeat_interval: 500ms
  suspect_timeout: 2s       # >= 2x heartbeat_interval
  dead_timeout: 5s          # > suspect_timeout; node is then removed from the ring
  request_timeout: 2s       # forwarding / replication RPC timeout
  peer_pool_size: 32        # idle connections kept per peer
  rebalance_batch: 256      # keys per migration batch

cache:
  max_memory: 256MB         # accepts B, KB/K, MB/M, GB/G (and KiB/MiB/GiB); 0 = unlimited
  max_keys: 0               # 0 = unlimited
  eviction_policy: lru      # lru | lfu | adaptive
  shards: 64                # rounded up to a power of two
  max_key_size: 4096
  max_value_size: 8MB

persistence:
  enabled: true
  fsync: everysec           # always | everysec | no
  snapshot_interval: 5m     # 0 disables periodic snapshots
  snapshot_wal_size: 64MB   # also snapshot when the active WAL segment exceeds this

intelligence:
  mode: off                 # off | monitor (observe + recommend) | active (observe + act)
  sample_rate: 0.25         # fraction of requests analysed (0,1]
  window: 1s                # analysis period (>= 100ms)
  hot_keys:
    threshold_ops: 1000     # cluster-wide reads/s at which a key is hot
    top_k: 64               # per-node heavy-hitter report size
    max_hot: 32             # maximum simultaneous hot keys
    extra_replication: true # copy hot keys to every node and serve them locally
  prewarm:
    enabled: false          # opt-in; requires origin.url (see BENCHMARKS.md scenario E)
    min_confidence: 0.5     # P(next | current) needed to prefetch
    max_inflight: 64
  adaptive_ttl:
    enabled: true
    refresh_ahead: true     # reload hot keys from the origin before they expire
    cold_ttl: 10m           # TTL given to idle keys without one ...
    idle_after: 5m          # ... idle at least this long ...
    memory_pressure: 0.85   # ... when memory use exceeds this fraction
  autoscale:
    enabled: true           # evaluated on the leader only
    target_ops_per_node: 20000
    high_watermark: 0.8     # scale out above this utilisation (current or forecast)
    low_watermark: 0.3      # scale in below this
    memory_high: 0.85
    horizon: 30s            # forecast horizon
    cooldown: 60s           # minimum time between scaling actions
    min_nodes: 1
    max_nodes: 16
    scale_out_command: ""   # optional shell hook to provision a machine
    scale_in_command: ""    # optional hook, called with the released node ID

origin:                     # optional backing store for read-through
  url: ""                   # e.g. http://10.0.0.9:7300/kv/{key} (200 = value, 404 = miss)
  timeout: 500ms
  ttl: 0s                   # TTL applied to values loaded from the origin (0 = none)

log:
  level: info               # debug | info | warn | error
  format: text              # text | json
```

## Shipped configurations

| File | Purpose |
|---|---|
| `configs/node1.yaml` … `node3.yaml` | one node per PC on a LAN (edit the IPs) |
| `configs/node4-standby.yaml` | optional 4th PC as a standby node for autoscaling |
| `configs/single.yaml` | single node on localhost |
| `configs/local/node1..4.yaml` | four processes on one PC (ports 700x/710x/720x) |
