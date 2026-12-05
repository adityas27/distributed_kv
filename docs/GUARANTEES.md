# Replication guarantees and known limitations

CachePilot is a **cache**: it favours availability and low latency over strict
consistency (an AP design, in CAP terms). This page states precisely what is
and is not guaranteed.

## Data placement

* Each key has `replication_factor` (N) owners: its primary and the next N−1
  distinct active nodes clockwise on the hash ring.
* With N = 2 and three nodes, any single node can fail without losing data.
  With N = 1 there is no redundancy (graceful shutdowns still hand data off).

## Writes

* A write is executed by the key's **primary**, which assigns a version from
  its hybrid logical clock (HLC), applies it, appends it to its WAL and then
  replicates it.
* `replication_mode: sync` — the client is answered after every *reachable*
  replica acknowledged, or after `request_timeout`. A replica that is down
  does **not** fail the write: the write is recorded as a hint and re-sent when
  the replica returns (hinted handoff), or the replica is replaced on the next
  topology change. Sync mode is therefore "best-effort synchronous", not a
  quorum write.
* `replication_mode: async` — the client is answered immediately; replication
  happens in the background (batched). If a replication queue overflows, the
  key is hinted instead of queued.
* If the primary is unreachable but not yet declared dead, writes for its keys
  return `TRYAGAIN` (they are not redirected, to avoid two writers for one key).
  This window lasts at most `dead_timeout` (default 5 s).

## Reads

* `read_policy: primary` (default) — reads are served by the primary, so a
  client sees its own acknowledged writes (read-your-writes) as long as the
  primary does not change. If the primary is unreachable, the read falls back
  to the next replica, which may lag in async mode.
* `read_policy: any` — an owning replica may answer locally. Lower latency,
  but reads can be stale by the replication delay.
* **Hot keys** (intelligence `active`): every node holds a copy and serves it
  locally. The primary replicates writes of hot keys to all nodes (and keeps
  doing so for a grace period after the key cools), so in sync mode copies are
  updated before the write is acknowledged; in async mode they lag by the
  replication delay.

## Conflict resolution

* Every stored value and every delete carries a version. All replication,
  migration, hinted handoff and WAL replay is **last-writer-wins by version**,
  which makes every transfer idempotent and order-insensitive.
* Deletes leave tombstones for 2 minutes so a delayed older write cannot
  resurrect a key. Tombstones are also shipped during rebalancing, so a node
  that missed a delete while down does not bring the key back.
* The HLC observes every version it receives, so a new primary after failover
  always issues larger versions than anything it holds, even if its wall clock
  is behind the old primary's.

## Durability

| `fsync` | Survives process crash (`kill -9`) | Survives OS crash / power loss |
|---|---|---|
| `always` | all acknowledged writes | all acknowledged writes |
| `everysec` (default) | all acknowledged writes | all but up to ~1 s of writes |
| `no` | all acknowledged writes | whatever the OS had flushed |

Additionally, with N ≥ 2, acknowledged writes in sync mode survive the loss of
the primary's disk, because a replica holds them.

## Failure handling

* Detection: suspect after `suspect_timeout` (2 s), dead after `dead_timeout`
  (5 s) of no direct heartbeat contact.
* On death, the ring shrinks; replicas become primaries; data is re-replicated
  to restore N copies.
* On recovery, the node replays its WAL, rejoins, and receives every newer
  write and delete from the nodes that were acting as primary.

## Known limitations

1. **Network partitions can cause divergent writes (split brain).** Each side
   of a partition treats the other as dead and keeps accepting writes. When
   the partition heals, conflicting writes to the same key are resolved by
   last-writer-wins: the write with the higher HLC version survives and the
   other is silently lost. There is no quorum or consensus protocol.
2. **Sync replication is not a quorum.** A write acknowledged while all
   replicas were unreachable exists on one node only until hinted handoff
   delivers it. If that node's disk is lost first, the write is lost.
3. **Brief unavailability on failure.** Writes to keys whose primary just
   failed return `TRYAGAIN` until failure detection completes (≤ `dead_timeout`).
4. **Stale reads after recovery.** A restarted node serves from its recovered
   (possibly stale) data for the short time between rejoining the ring and
   receiving the catch-up push from its peers (typically well under a second
   on a LAN).
5. **Full-mesh heartbeats** cost O(n²) messages; designed for LAN clusters of
   up to a few dozen nodes, not hundreds.
6. **Rebalancing scans all local keys** on each topology change. Fine for
   millions of keys per node; not tuned for much larger datasets.
7. **TTL precision** is ~100 ms for active expiry (lazy expiry on access is
   exact). TTLs survive replication as relative durations; a node's own WAL
   stores absolute local time, so a large *local* clock jump while a node is
   down shifts its recovered TTLs.
8. **No authentication or TLS.** Run CachePilot on a trusted network. The
   admin HTTP endpoints (role changes, leave, snapshot) are unauthenticated.
9. **Command subset.** Strings only (GET, SET [EX|PX], DEL, EXISTS, TTL/PTTL,
   EXPIRE/PEXPIRE, PERSIST, MGET, PING, ECHO, DBSIZE, INFO). No lists, hashes,
   transactions, pub/sub or Lua. `DBSIZE` and `INFO` are per node.
10. **Intelligence is statistical.** Hot-key detection samples requests
    (default 25%) and is window-based (default 1 s), so a burst shorter than
    a window may not be detected; prefetching only learns *exact* key
    sequences it has seen at least 3 times.
11. **Autoscaling without provisioning hooks** can only activate standby
    nodes that are already running; `scale_out_command` integration with real
    infrastructure is provided as a hook but was not tested against a cloud API.
12. **Benchmark caveats**: see [BENCHMARKS.md](BENCHMARKS.md) — all measured
    on one laptop with client and servers sharing the CPU.
