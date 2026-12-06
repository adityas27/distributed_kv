# Testing

CachePilot is tested at four levels. The first three run automatically with
`go test`; the fourth needs real hardware and is a documented manual
procedure.

| Tier | Where | Network | What it proves |
|---|---|---|---|
| 1. Unit | `internal/*/…_test.go` | none | data structures and algorithms in isolation |
| 2. In-process cluster ("simulated network") | `internal/node/*_test.go` | real TCP on 127.0.0.1, several nodes in **one process** | routing, replication, failure detection, rebalancing, intelligence actions |
| 3. Multi-process | `test/e2e` | real TCP on 127.0.0.1, each node a **separate OS process** of the real binary, hard-killed | crash behaviour of the actual binary, WAL recovery across process restarts |
| 4. Multi-PC | manual, below | real LAN between **separate physical machines** | real network latency, firewalls, advertised addresses, cable pulls |

Tiers 2 and 3 use loopback: they exercise every code path of the network
stack but not real-world packet loss, latency or NIC behaviour. Only tier 4
does.

## Running the automated tests

```bash
go vet ./...
go test ./...                      # all tiers 1-3 (~40 s)
go test -short ./...               # skip the multi-process tests
go test -race ./...                # race detector (needs cgo + a C compiler)
go test -race -count=10 ./internal/node   # flakiness check
```

On Windows the race detector needs a 64-bit GCC on `PATH` (for example the
portable WinLibs MinGW-w64 build) and `CGO_ENABLED=1`.

Fuzzing (run each for as long as you like):

```bash
go test ./internal/protocol    -run=^$ -fuzz=FuzzReadCommand  -fuzztime=60s
go test ./internal/protocol    -run=^$ -fuzz=FuzzReadReply    -fuzztime=60s
go test ./internal/persistence -run=^$ -fuzz=FuzzDecodePayload -fuzztime=60s
```

Set `CP_TEST_LOG=1` to see node logs from the integration tests.

## What is covered

| Area | Tests |
|---|---|
| RESP protocol | array & inline parsing, pipelining, malformed/oversized input, reply round-trip; fuzzers for commands and replies |
| Engine | get/set/delete, last-writer-wins versions, tombstones blocking resurrection, lazy + active TTL expiry, key and memory limits with exact accounting, LRU vs LFU vs adaptive hit ratio under scan pollution, 16-goroutine mixed workload |
| WAL / recovery | record round-trip, single-bit corruption detection, replay, torn tail truncation then further writes, snapshot + compaction, corrupt snapshot fallback, group commit under 3 fsync policies with snapshots racing writers, size-triggered snapshot; decoder fuzzer |
| Ring | balance across 5 nodes (±15%), minimal movement on join (only to the new node, ~1/4), order independence, distinct owners |
| Config | shipped YAML files load and validate; overrides; 8 classes of invalid config rejected |
| Clock | monotonic & unique under concurrency; observing a far-future version (clock skew) |
| Intelligence | Space-Saving finds true heavy hitters with bounded error; Holt forecasts a ramp and decays; Markov prediction and memory bound; hot-key detection, promotion, hysteresis, cooling, grace period; predicted hot key on a ramp; monitor mode never acts; prefetch of learned successor; `Record` never blocks (drops when behind); sampling rate rescaling; autoscaler scale-out (cheapest standby), scale-in (most expensive, never below min, never the leader), predictive scale-out on a ramp |
| Cluster (in-process) | all single-node commands; cross-node access; exact placement on RF owners; delete replication; crash of a node → failover with RF restored → restart from WAL → catch-up on missed writes **and deletes**; dynamic join rebalancing (≈half the keys move to the 4th node, placement exact); graceful leave with RF=1 loses nothing; standby owns nothing until activated; 12 concurrent writers through 3 entry nodes converge to identical versions on all replicas; hinted handoff repairs a replica that missed writes; hot key copied to all nodes, served locally, writes reach all copies, extra copies released when cool; read-through origin + prefetch hits; reads fall back to replica / writes return TRYAGAIN while the primary is unreachable; cluster-aware client causes zero forwards |
| Regressions | WAL failure is never acknowledged as OK; overlong-varint record rejected (fuzzer corpus); cluster client topology refresh is single-flight; autoscaler ignores a burst that has already ended |
| Multi-process | hard kill of one of three processes → failover, re-replication to exactly 2 copies, restart, catch-up; `kill -9` of a single node after 2000 writes + 100 deletes → exact recovery; 4th process joins (rebalance) and a graceful leave via the admin API loses nothing |

Results of the latest run are recorded in
[IMPLEMENTATION_STATUS.md](IMPLEMENTATION_STATUS.md).

## Multi-PC validation procedure (tier 4)

Needs three PCs (A, B, C) on one LAN, each with the `cachepilot` and `cpctl`
binaries, and optionally a fourth machine (or one of the three) to run
`cpbench`. Replace IPs as appropriate. Tick each check.

### Setup

1. Deploy as in [DEPLOYMENT.md §3](DEPLOYMENT.md#3-three-pcs-on-a-lan) and
   start the node on each PC.
2. From PC A: `cpctl -a <A>:7001 status` → three nodes `alive`, ring of 3,
   each owning ~33%. ☐
3. Open `http://<A>:7201/` from PC B's browser → dashboard shows three node
   cards with their own hostnames. ☐

### Data path

4. `cpctl -a <A>:7001 SET lan:1 hello`, then `cpctl -a <C>:7001 GET lan:1` →
   `hello`. ☐
5. Write 1000 keys through PC A:
   `cpbench -addrs <A>:7001 -preload-only -keys 1000` and check
   `DBSIZE` on all three nodes sums to 2000 (RF 2). ☐
6. Throughput across the LAN:
   `cpbench -addrs <A>:7001,<B>:7001,<C>:7001 -duration 20s` from a fourth
   machine; record ops/s and p99 (expect higher latency than loopback). ☐

### Failure and recovery

7. **Cable pull**: unplug PC B's network cable (or disable Wi-Fi). Within
   ~5 s A and C show B as `dead`, the ring shrinks to 2. ☐
8. `GET lan:1` and a sample of the 1000 keys through A and C still succeed;
   `DBSIZE` on A + C = 2000 (replication factor restored). ☐
9. While B is disconnected: `SET lan:1 changed` through A. ☐
10. Reconnect B. Within a few seconds it is `alive` again (no restart
    needed), ring back to 3, and `GET lan:1` through B returns `changed`. ☐
11. **Process crash**: on PC C close the window / `kill -9` the process.
    Same checks as 7–8. Restart it: the log shows `recovered state … keys=N`
    and it rejoins. ☐
12. **Power-cycle** (optional): reboot PC A (`fsync: everysec`); after it
    comes back and the node restarts, data written more than ~1 s before the
    reboot is present. ☐

### Membership changes

13. Start a 4th node (`configs/node4-standby.yaml`, edit IPs) → it appears
    as `standby`, owns 0 keys. `cpctl role node4 active` → ring of 4, keys
    migrate to it (dashboard ownership bar). ☐
14. `Ctrl+C` on node4 → graceful leave; all keys remain readable. ☐

### Intelligence over the LAN

15. `cpctl -a <A>:7001 hot -n 100000 -c 16 product:1` → dashboard lists
    `product:1` as hot, decision log shows a replica allocation, DBSIZE shows
    the key on all three PCs, PC A's `hot_local_reads` grows. ☐
16. Run the autoscaling step of the demo (`scripts/demo.ps1 -External`) with
    node4 as standby → leader activates node4 under load and releases it
    after the load stops. ☐

Record the outcome (date, hardware, OS, network type, measured numbers) in
`docs/IMPLEMENTATION_STATUS.md`.
