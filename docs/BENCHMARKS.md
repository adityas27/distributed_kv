# Benchmarks

All numbers below were measured on **one laptop** (Intel Core Ultra 7 155U,
12 cores / 14 threads, a 15 W mobile CPU, 15.5 GB RAM), with the benchmark
client and every server process **on the same machine** over loopback. They
are useful for comparing configurations against each other on that
machine; they are *not* absolute capacity figures, and they cannot show
horizontal scaling (all "nodes" share one CPU). The client competes with the
servers for CPU, so latencies include client-side queuing.

Raw results (JSON per run) are in [benchmarks/raw/](benchmarks/raw/); the
generated tables are in [benchmarks/](benchmarks/).

## Method

* **Same client for everything.** `cpbench` speaks RESP, so CachePilot and
  Redis are driven by identical client code, connection counts and workloads.
* **Steady state only.** The keyspace is preloaded in a separate step; server
  CPU (process CPU time) and counters are measured as before/after deltas
  around the measured window only (plus 2–4 s unmeasured warm-up).
* **Interleaved rounds.** Each scenario's variants run 3 times, interleaved,
  with the order reversed (Windows) or rotated (Linux) between rounds, and we
  report the **median** with the min–max range. This matters: an early
  non-interleaved run showed intelligence `active` 22% slower than `off`,
  which disappeared once the order was varied — it was thermal throttling of
  whichever configuration ran later, not overhead. Run-to-run variation on
  this laptop is about ±15%, so differences smaller than that are not
  meaningful.
* **Defaults:** 50 client connections, 12 s measured, 128-byte values,
  100 000 keys, no persistence unless stated.

Reproduce:

```powershell
.\scripts\bench.ps1 -Rounds 3 -Duration 12          # Windows: scenarios A-F
```
```bash
ROUNDS=3 scripts/bench-redis-linux.sh 12 50         # Linux: Redis baseline (scenario A)
go test ./internal/node -run '^$' -bench RequestPath -count 5   # hot-path overhead
go test ./internal/engine -run Eviction -v                      # eviction policy hit ratios
```

## Summary

| Question | Answer (this machine) |
|---|---|
| Does the intelligence layer slow GET/SET? | Not measurably end to end. In isolation it adds **~20–45 ns per request** (≈0.1% of the server CPU spent per request). |
| Hot keys: does automatic replica allocation help? | **Yes:** +22% and +34% median throughput in two independent suites, p99 −32%, forwarded requests −28%. Round-to-round ranges overlap. |
| What does replication cost (write-heavy)? | RF 2 async −25% throughput, RF 2 sync −45% vs RF 1. |
| Predictive prewarming? | Works mechanically (72% of prefetched keys were read) but **no measurable end-to-end gain** on our workload → **off by default**. |
| Adaptive eviction? | +15 hit-ratio points over LRU under scan pollution (engine level); **no difference** on a shifting-Zipf workload. |
| vs Redis? | CachePilot reached higher throughput and lower latency on this machine **by using ~4× more CPU**; **Redis is ~3× more CPU-efficient per operation.** |
| Scaling 1 → 3 nodes? | Cannot be measured on one machine (3 nodes were 12% *slower* sharing one CPU). Needs the multi-PC setup. |

## A. Redis baseline and intelligence overhead (single node)

Both servers native on **Linux** (WSL2, same laptop), Redis 8.0.5 from
Ubuntu (jemalloc). Redis tested single-threaded (default) and with
`io-threads 4`. Workload: Zipf 1.1, 90% GET. 3 interleaved rounds.

| Config | median ops/s | range | GET p50 µs | GET p99 µs | server CPU (cores) | ops per CPU-second | peak RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|
| CachePilot, intelligence off | 82 718 | 71 484–95 977 | 446 | 2 999 | 3.53 | 23 433 | 74 |
| CachePilot, intelligence monitor | 82 883 | 59 622–90 365 | 446 | 2 726 | 3.74 | 22 161 | 91 |
| CachePilot, intelligence active | 88 720 | 79 245–95 162 | 446 | 2 726 | 3.68 | 24 109 | 93 |
| Redis 8.0.5, io-threads 1 | 66 536 | 59 964–79 711 | 653 | 3 629 | 0.87 | **76 478** | 38 |
| Redis 8.0.5, io-threads 4 | 57 451 | 55 666–70 561 | 718 | 3 992 | 1.88 | 30 559 | 41 |

With durability on (50% writes, uniform keys):

| Config | median ops/s | GET p99 µs | server CPU (cores) | ops per CPU-second |
|---|---:|---:|---:|---:|
| CachePilot, WAL `fsync everysec` | 74 075 | 2 999 | 3.87 | 19 141 |
| Redis, AOF `appendfsync everysec`, io-threads 4 | 62 202 | 3 299 | 1.98 | 31 415 |

**Interpretation.**
* The three intelligence modes are within run-to-run noise of each other.
* CachePilot's higher throughput comes from using more cores (Go
  goroutine-per-connection across 3.5–3.9 cores), not from doing less work
  per request: per CPU-second Redis does about 3× more operations. On a
  machine where the server has dedicated cores and the client runs elsewhere
  the ranking could differ; we have not measured that.
* `io-threads 4` did not help Redis here; with the client and server on the
  same power-limited mobile CPU, the extra threads mostly compete with the
  client for cores.
* CachePilot uses ~2× Redis' memory for the same 100k keys (Go runtime,
  per-entry metadata for eviction and versions).

The Redis available natively on Windows is a community port (msys2) with an
emulated event loop; it ran at ~18k ops/s and is **not** used for
comparisons.

### Hot-path overhead in isolation

`BenchmarkRequestPath` serves GET/SET (90/10) through the node's command
handler in-process, 14 goroutines, no network, 5 runs each:

| intelligence | ns/op (median) | allocs/op |
|---|---:|---:|
| off | 170 | 2 |
| monitor | 217 | 2 |
| active | 191 | 2 |

The cost is the sampled, non-blocking enqueue of an event (25% sample rate);
analysis itself runs on a separate goroutine. Monitor and active differ only
within noise.

## B. Hot keys on a 3-node cluster

Workload: 50% of requests go to 3 hot keys, 95% reads; clients spread
round-robin over the three nodes (not cluster-aware, so most requests need a
forwarding hop when intelligence is off). Second suite (with server-side
counters):

| Config | median ops/s | range | GET p50 µs | GET p99 µs | forwarded | hot-key reads served locally |
|---|---:|---:|---:|---:|---:|---:|
| intelligence off | 19 655 | 15 639–28 585 | 2 253 | 9 412 | 229 907 | 0 |
| intelligence active | **24 024** | 23 912–36 264 | **1 862** | **6 429** | **164 538** | **128 694** |

The first suite gave 25 937 → 34 781 ops/s (+34%), p50 1 693 → 1 272 µs,
p99 5 313 → 4 391 µs. Both suites show the same direction and mechanism:
hot keys are detected within a few windows, copied to every node, and then
read locally, removing ~28% of forwarding hops. The absolute numbers differ
between suites because of thermal state; the ranges overlap, so treat the
gain as "about +20–35% on this machine", not as a precise figure.

## C. Replication overhead (write-heavy, 90% SET)

3 nodes, cluster-aware client (no forwarding), uniform keys:

| Config | median ops/s | range | GET p99 µs | server CPU (cores) |
|---|---:|---:|---:|---:|
| RF 1 | 41 905 | 28 585–42 526 | 3 629 | 3.96 |
| RF 2, async | 31 496 (−25%) | 28 008–32 476 | 4 830 | 4.87 |
| RF 2, sync | 22 938 (−45%) | 21 877–24 011 | 3 299 | 5.39 |

Sync replication waits one extra network round trip per write (batched with
concurrent writes to the same peer); async removes the wait but still pays
the CPU of shipping each write.

## D. Scaling (1 vs 3 nodes, same machine)

| Config | median ops/s | range |
|---|---:|---:|
| 1 node | 45 789 | 42 248–48 874 |
| 3 nodes | 40 236 | 38 313–43 398 |

On one machine three nodes share the same CPU, so adding nodes adds
overhead (heartbeats, three runtimes) without adding capacity. This
benchmark does **not** say anything about multi-PC scaling; that requires the
three-PC setup in [TESTING.md](TESTING.md#multi-pc-validation-procedure-tier-4).

## E. Predictive prewarming (read-through origin)

Single node, origin with 2 ms latency, origin TTL 3 s, session workload
(profile → orders → cart → recs of a Zipf-popular entity), sample rate 1.0:

| Config | median ops/s | GET p50 µs | GET p99 µs | engine hit ratio | origin fetches | prefetched | prefetch hits |
|---|---:|---:|---:|---:|---:|---:|---:|
| intelligence off | 34 848 | 539 | 4 391 | 83.8% | 90 897 | 0 | 0 |
| intelligence active | 29 952 | 593 | 5 313 | 83.0% | 83 070 | 15 976 | 11 450 |

The predictor is accurate (72% of prefetched keys were subsequently read) but
the end-to-end result is no better: by the time a prefetch completes the
client has often already asked for the key (read-through then serves it),
and the extra origin traffic and bookkeeping cost CPU. Because the brief is
not to ship AI without a measurable benefit, **prewarming is disabled by
default** (`intelligence.prewarm.enabled: false`) and remains available for
workloads with slower origins and more time between related reads, where it
may help — we have not demonstrated that.

## F. Eviction under a shifting workload

Single node, 12 MB budget (~25% of a 200k-key working set), cache-aside,
Zipf 1.05 popularity whose ranking shifts every 5 s:

| Config | median ops/s | hit ratio (r1 / r2 / r3) |
|---|---:|---|
| LRU, intelligence off | 37 429 | 84.1 / 83.6 / 83.4 % |
| LFU, intelligence off | 38 342 | 84.2 / 83.7 / 82.8 % |
| adaptive (LRFU + hints), intelligence active | 40 055 | 84.0 / 83.5 / 81.9 % |

No meaningful difference. Under scan pollution (one-off keys mixed with a
reused working set; `TestEvictionPoliciesUnderScanPollution`, engine level,
deterministic) the policies do separate:

| Policy | hit ratio |
|---|---:|
| LRU | 43.5% |
| LFU | 58.5% |
| adaptive (LRFU) | 58.7% |
| adaptive + intelligence hints | 59.0% |

(The workload's achievable maximum is ~60%.) `adaptive` is therefore kept as
the default in the LAN configs: it matches LRU on recency-friendly workloads
and is much better when scans pollute the cache.

## Bugs found by benchmarking

* The cluster-aware client started one background topology refresh per
  request whenever its topology was stale, flooding nodes with connections
  ("connection refused"). Fixed (single-flight refresh, regression test);
  the affected runs were discarded and re-run.
* The first prewarm benchmark reported 100% hit ratio for both variants
  because read-through hides misses from the client; the harness now records
  server-side counters.
