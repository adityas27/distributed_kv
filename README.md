# CachePilot

**An AI-assisted distributed cache in Go.** CachePilot nodes run on separate
machines on a LAN, split the keyspace with consistent hashing, replicate every
key, survive node crashes and network failures, persist data with a
write-ahead log, and run an asynchronous intelligence layer that detects hot
keys, prewarms data it predicts will be read, adapts TTLs and eviction, and
autoscales the cluster — without slowing down the request path.

It speaks the Redis protocol (RESP), so `redis-cli` and any Redis client
library work out of the box for the supported commands.


```
  PC A (node1)          PC B (node2)          PC C (node3)          PC D (node4, standby)
 ┌────────────┐        ┌────────────┐        ┌────────────┐        ┌────────────┐
 │ 7001 client│◄──────►│ 7001 client│◄──────►│ 7001 client│◄──────►│ 7001 client│
 │ 7101 cluster  heartbeats · forwarding · replication · rebalancing · prefetch   │
 │ 7201 http  │  dashboard · JSON API · Prometheus metrics                       │
 └────────────┘        └────────────┘        └────────────┘        └────────────┘
```

## Features

| Area | What you get |
|---|---|
| Core cache | concurrent sharded store, `GET/SET/DEL/EXISTS/TTL/EXPIRE/PERSIST/MGET`, TTL (lazy + active expiry), LRU / LFU / adaptive (LRFU) eviction, memory and key limits |
| Distribution | consistent hashing with virtual nodes, any node accepts any request and forwards it, cluster-aware Go client that routes directly |
| Replication | configurable factor, sync or async, batched per peer, versioned last-writer-wins, hinted handoff for replicas that missed writes |
| Membership | seed-based discovery, full-mesh heartbeats with gossip, suspect/dead failure detection, automatic re-admission, dynamic join/leave, standby nodes |
| Rebalancing | automatic key migration on every topology change (hottest keys first), catch-up of restarted nodes including deletes |
| Persistence | segmented WAL with CRC32C and group commit (`always` / `everysec` / `no`), snapshots with compaction, torn-write-safe crash recovery |
| Intelligence | workload monitoring, hot-key detection (Space-Saving) and prediction (Holt), automatic hot-key replica allocation, predictive prewarming (Markov), refresh-ahead and adaptive TTLs, eviction hints, predictive cost-aware autoscaling — `off` / `monitor` / `active` |
| Observability | web dashboard on every node, `cpctl top` terminal dashboard, JSON API, Prometheus `/metrics`, structured logs |

## Quick start

Requires Go 1.23+ to build (developed with Go 1.27).

```bash
go build -o bin/ ./cmd/...                         # cachepilot, cpctl, cpbench, cporigin

# single node
./bin/cachepilot --config configs/single.yaml
./bin/cpctl SET greeting "hello world"
./bin/cpctl GET greeting
redis-cli -p 7001 GET greeting                     # standard Redis tooling works too
# dashboard: http://127.0.0.1:7201/
```

Three nodes on one PC (separate processes):

```powershell
.\scripts\local-cluster.ps1 start      # Windows
scripts/local-cluster.sh start         # Linux / macOS
bin\cpctl top                          # live terminal dashboard
```

Three PCs on a LAN — on each PC (changing the IP):

```bash
cachepilot --config configs/node1.yaml --advertise 192.168.1.101 \
           --seeds 192.168.1.101:7101,192.168.1.102:7101,192.168.1.103:7101
```

See [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md) for firewall rules and
troubleshooting.

## Documentation

| Document | Contents |
|---|---|
| [ARCHITECTURE.md](docs/ARCHITECTURE.md) | components, request path, storage, persistence, membership, replication, rebalancing, folder structure |
| [CONFIGURATION.md](docs/CONFIGURATION.md) | every YAML option and command-line flag, ports |
| [DEPLOYMENT.md](docs/DEPLOYMENT.md) | single node, multiple processes, three-PC LAN, standby nodes, origin, shutdown |
| [INTELLIGENCE.md](docs/INTELLIGENCE.md) | the intelligence layer's algorithms and how it stays off the hot path |
| [GUARANTEES.md](docs/GUARANTEES.md) | replication and durability guarantees, known limitations |
| [TESTING.md](docs/TESTING.md) | test tiers, how to run them, multi-PC validation procedure |
| [BENCHMARKS.md](docs/BENCHMARKS.md) | methodology and measured results, including the Redis baseline |
| [EXHIBITION.md](docs/EXHIBITION.md) | step-by-step demonstration guide |
| [IMPLEMENTATION_STATUS.md](docs/IMPLEMENTATION_STATUS.md) | what is done, test results, open issues |

## Repository layout

```
cmd/            cachepilot (node), cpctl (CLI + top), cpbench (benchmark), cporigin (demo origin DB)
internal/       protocol, engine, persistence, ring, cluster, server, node, intelligence, observability, config
pkg/client/     Go client library (single-node and cluster-aware)
configs/        LAN node configs, standby node, single node, local multi-process configs
scripts/        local cluster, benchmark suites, exhibition demo, firewall helper
test/e2e/       multi-process end-to-end tests
docs/           documentation
```

## Testing

```bash
go vet ./...
go test ./...            # unit, in-process cluster, and multi-process tests
go test -race ./...      # race detector (needs cgo)
```

## History

This repository started as a simpler distributed KV prototype. It was
rewritten as CachePilot; the original implementation is preserved at the git
tag `legacy-v1` (and branch `legacy-v1-branch`).
