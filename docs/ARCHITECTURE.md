# CachePilot architecture

CachePilot is a distributed in-memory key-value cache written in Go. Each
node is one process. Nodes find each other through seed addresses, split the
keyspace with a consistent-hash ring, replicate every key to a configurable
number of nodes, persist data with a write-ahead log, and run an optional
asynchronous intelligence layer that watches the workload and tunes the
cluster.

## Process view

```
              clients (redis-cli, cpctl, cpbench, any Redis client library, pkg/client)
                                         │ RESP over TCP (client_port, default 7001)
 ┌───────────────────────────────────────▼──────────────────────────────────────────┐
 │ node                                                                             │
 │  server (client port) ──► router ──► local engine?  ──yes──► engine (sharded)    │
 │                              │                                  │                │
 │                              └─no─► forward to primary ──┐      ▼                │
 │                                     (CP.FWD, peer pool)  │   persistence         │
 │                                                          │   (WAL + snapshots)   │
 │  replicator ◄── writes as primary ─────────────────────── │                       │
 │   (batched CP.APPLY per peer, hinted handoff)             │                       │
 │  membership (heartbeats + gossip) ──► hash ring ──► rebalancer                   │
 │  intelligence (async) ◄── sampled events (non-blocking)                          │
 │  HTTP: dashboard, JSON API, /metrics (http_port, default 7201)                   │
 └───────────────▲─────────────────────────────────────────────▲───────────────────┘
                 │ cluster_port (default 7101): CP.HB, CP.FWD, CP.APPLY, CP.PREFETCH
                 ▼                                             ▼
               other nodes (same PC or other PCs on the LAN)
```

Three ports per node, all configurable, all bound to `network.bind_addr`:

| Port | Default | Used for |
|---|---|---|
| client | 7001 | RESP commands from applications (`GET`, `SET`, `DEL`, …) |
| cluster | 7101 | node-to-node: heartbeats/gossip, request forwarding, replication, migration, prefetch |
| http | 7201 | web dashboard, JSON API (`/api/*`), Prometheus `/metrics`, admin actions |

Each node advertises `network.advertise_addr` (its LAN IP) to the others, so
nodes can bind to `0.0.0.0` and still be reachable from other PCs.

## Folder structure

```
cmd/
  cachepilot/      the node binary
  cpctl/           CLI: interactive shell, one-shot commands, `top` terminal dashboard, admin
  cpbench/         benchmark / load generator (CachePilot and Redis, same client code)
  cporigin/        simulated slow origin database (read-through / prewarm demos)
internal/
  protocol/        RESP2 encoder/decoder (inline + multibulk, limits, fuzzed)
  engine/          sharded in-memory store: versions, TTL, tombstones, LRU/LFU/adaptive eviction
  persistence/     segmented WAL with CRC32C + group commit, snapshots, crash recovery
  ring/            consistent hash ring with virtual nodes
  cluster/         membership & failure detection, peer connection pool, hybrid logical clock
  server/          generic RESP TCP server (pipelining aware)
  node/            composes everything: routing, replication, rebalancing, origin, HTTP API
  intelligence/    workload analysis, hot keys, forecasting, prewarm, adaptive TTL, autoscaler
  observability/   lock-free latency histograms, rate meters, logging, embedded dashboard
  config/          YAML configuration, defaults and validation
pkg/client/        Go client (single-node and cluster-aware)
configs/           node1-3.yaml (LAN), node4-standby.yaml, single.yaml, local/ (one PC)
scripts/           local cluster, benchmarks, exhibition demo, firewall helper
test/e2e/          multi-process tests (real binaries, hard kills)
docs/              this documentation
```

Dependency direction is strictly downward: `node` depends on everything
below it; `engine`, `ring`, `protocol` and `persistence` depend on nothing
inside the project. The intelligence layer reaches the node only through the
small `Actuator` interface, so it can be disabled (`mode: off`) without
affecting anything else.

## Request path

1. The `server` reads a RESP command. Pipelined commands are executed back to
   back and their replies are flushed together.
2. The `router` hashes the key on the current ring:
   - **GET**: served locally if this node is the key's primary, if
     `read_policy: any` and this node is a replica, or if the key is currently
     *hot* and a local copy exists. Otherwise forwarded to the primary over a
     pooled connection; if the primary is unreachable the next replica is tried.
   - **SET / DEL / EXPIRE**: executed on the primary only (forwarded if needed).
3. On the primary a write gets a version from the node's hybrid logical clock,
   is applied to the engine, appended to the WAL and handed to the replicator.
   In `sync` mode the reply waits for replica acknowledgements (bounded by
   `request_timeout`); in `async` mode it returns immediately.

### Engine

* 64 shards (configurable), each a map behind an `RWMutex`.
* `GET` takes only a read lock; recency/frequency metadata is updated with
  atomics, so readers never serialise on each other.
* Eviction is sampled (as in Redis): when over `max_memory`/`max_keys`, a few
  random entries are sampled and the lowest-scoring one is evicted.
  - `lru`: least recent access.
  - `lfu`: Redis-style logarithmic counter with time decay.
  - `adaptive`: LRFU (exponentially decayed access frequency, half-life 30s),
    plus "protect" hints from the intelligence layer for hot/predicted-hot keys.
* Every entry carries a version; `Apply` is last-writer-wins. Deletes leave a
  tombstone (2 minutes) so an older, delayed write cannot resurrect a key.
* TTLs are lazily checked on access and actively swept in the background.

### Persistence

* Mutations are logged to `wal-<seq>.log` segments. Records are
  `[len][crc32c][op|version|expireAt|key|value]`.
* Group commit: concurrent writers append to a shared batch that one flusher
  writes with a single `write` (and a single `fsync` for `fsync: always`).
* `fsync` policies: `always` (every ack is on disk), `everysec` (every ack is
  in the OS, fsync each second — survives process crashes, may lose ≤1s on
  power loss), `no` (OS decides).
* Snapshots: the WAL is rotated, the engine is streamed to
  `snapshot-<seq>.snap` (written to a temp file, fsynced, renamed), then older
  segments are deleted. Because memory is updated *before* the log, everything
  in older segments is guaranteed to be in the snapshot; records racing with
  the snapshot are replayed on top idempotently (by version).
* Recovery loads the newest *valid* snapshot (a trailer record with the entry
  count must match) and replays newer segments. A torn record at the end of the
  last segment (crash mid-write) is detected by CRC and truncated.

### Cluster membership and failure detection

* A node starts by heartbeating its seeds; any reply carries the full member
  list, so one reachable seed is enough to join.
* Every `heartbeat_interval` (500 ms) each node heartbeats every member
  directly (full mesh — fine for LAN clusters of tens of nodes). Heartbeats
  carry the sender's member list (gossip), load figures and hot-key report.
* No contact for `suspect_timeout` (2 s) → *suspect* (still owns data);
  `dead_timeout` (5 s) → *dead*, removed from the ring. Dead nodes keep being
  probed, so a recovered node is re-admitted automatically.
* Incarnation numbers (process start time) distinguish a restarted node from
  stale information; role epochs version the active/standby role.
* The ring contains every *active* member that is alive or suspect. A
  *standby* member is part of the cluster (it can accept and forward client
  requests) but owns no data until activated.
* The leader (lowest node ID on the ring) is the only node that makes
  cluster-wide autoscaling decisions.

### Replication

* `replication_factor` N: the primary plus the next N−1 distinct nodes
  clockwise on the ring.
* The replicator keeps a queue per peer; workers drain the queue and ship
  whatever is pending as one `CP.APPLY` batch, so many writes share one round
  trip under load.
* TTLs travel as *remaining* milliseconds, so clock differences between PCs
  do not shift expiry.
* Failed deliveries become **hints** (key → peer). Once the peer is reachable
  again the *current* state of each hinted key is re-sent (hinted handoff). If
  hints overflow, a full sync of that peer's keys is done instead.

### Rebalancing

On every ring change (join, leave, failure, recovery, activation) each node
scans its keys and compares the owners in the previous ring P with the new
ring N:

* not an owner in N → hand the key to every owner in N, then drop it;
* primary in N → push to owners that are new in N;
* was primary in P but not in N → push to the new primary (this is how a
  restarted node catches up on writes and deletes it missed; deletes travel as
  versioned tombstones).

Transfers are last-writer-wins, so duplicates are harmless. Keys are sent
most-recently-used first, which prewarms new owners with the data most likely
to be read next. A 30-second anti-entropy sweep also hands off any stray keys.

## Intelligence layer

See [INTELLIGENCE.md](INTELLIGENCE.md). In short: the request path only
samples events into a bounded channel with a non-blocking send (events are
dropped, never waited for); one background goroutine analyses them once per
window and acts through the node's `Actuator`. `mode: off` removes even the
sampling call.

## Observability

* `GET /` – single-page dashboard; it polls `/api/overview`, which the node
  assembles by querying every member's `/api/node` server-side.
* `GET /api/node`, `/api/cluster`, `/api/intelligence`, `/api/topology`,
  `/health`, `/metrics` (Prometheus text format).
* `POST /api/admin/role?node=<id>&role=active|standby`, `/api/admin/snapshot`,
  `/api/admin/leave` (graceful leave with data handoff).
* `cpctl top` renders the same overview in a terminal.
