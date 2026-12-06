# Implementation status

Last updated: 2026-12-06. Branch `cachepilot-revamp`. The pre-revamp code is
preserved at tag `legacy-v1` / branch `legacy-v1-branch`.

## Summary

The project was rewritten from a single-package prototype into the layered
CachePilot architecture described in [ARCHITECTURE.md](ARCHITECTURE.md).
Every feature below is implemented and covered by automated tests, except
where marked. Multi-PC operation is implemented and tested across separate
processes on one machine; it has **not yet been validated on three physical
PCs** (no hardware was available) — see "Not yet validated".

## Feature status

| Area | Status | Verified by |
|---|---|---|
| Concurrent sharded store, GET/SET/DEL (+EXISTS, TTL, EXPIRE, PERSIST, MGET) | done | unit, cluster, e2e tests |
| TTL (lazy + active expiry) | done | `TestTTLLazyAndActive`, `TestSingleNodeCommands` |
| LRU / LFU / adaptive (LRFU) eviction, memory & key limits | done | eviction tests incl. exact memory accounting |
| RESP protocol (redis-cli compatible), pipelining | done | protocol tests + 2 fuzzers; manual redis-cli check |
| Consistent hashing with virtual nodes | done | balance, minimal-movement tests |
| Configurable replication (factor, sync/async), versioned LWW | done | placement, convergence tests |
| Hinted handoff | done | `TestHintedHandoffRepairsReplica` |
| WAL (CRC32C, group commit, 3 fsync policies), snapshots, compaction | done | persistence tests + fuzzer |
| Crash recovery (torn tail truncation, corrupt snapshot fallback) | done | persistence tests, `TestProcessCrashRecoveryFromWAL` (kill -9) |
| WAL failure is reported to the client (never acknowledged as OK) | done | `TestWALFailureIsNotAcknowledged` |
| Health monitoring: heartbeats, suspect/dead detection, re-admission | done | cluster + e2e failover tests |
| Seed-based discovery, dynamic join, graceful leave with handoff | done | join/leave tests (in-process and multi-process) |
| Key redistribution and replica reassignment | done | placement checked after join, failure, recovery, activation |
| Configurable bind/advertise addresses, 3 ports, YAML + flag overrides | done | config tests; LAN configs shipped |
| Graceful shutdown (handoff, announce, final snapshot) | done | `TestGracefulLeaveHandsOffData`, e2e leave |
| Intelligence: monitoring, hot-key detection & prediction | done | intelligence unit tests, `TestHotKeyReplicaAllocation` |
| Intelligence: automatic hot-key replica allocation | done, **measured benefit** | scenario B (+22–34% throughput) |
| Intelligence: predictive cost-aware autoscaling of standby nodes | done | autoscaler tests incl. ended-burst regression; demo rehearsal |
| Intelligence: predictive prewarming (Markov) | done, **opt-in** (no measured end-to-end gain) | `TestPrewarmAndReadThrough`, scenario E |
| Intelligence: adaptive TTL (refresh-ahead, cold TTL) | done | code paths exercised; **no dedicated benchmark** |
| Intelligence: intelligent eviction hints | done | engine hit-ratio test |
| Intelligence off ⇒ core unaffected; never blocks requests | done | `TestRecordNeverBlocks`, request-path microbenchmark |
| Web dashboard, `cpctl top`, JSON API, Prometheus metrics | done | dashboard JS run against live cluster data; manual |
| Cluster-aware Go client | done | `TestClusterClientRoutesToPrimary`, refresh regression test |
| Benchmark tool + reproducible suites (Windows and Linux) | done | results in [BENCHMARKS.md](BENCHMARKS.md) |
| Exhibition demo script | done | full non-interactive rehearsal on one PC |
| Semantic caching for LLM applications | **not implemented** | optional extension; deprioritised |

## Test results (latest run)

Environment: Windows 11, Go 1.27.4, WinLibs GCC 16.2 (for `-race`),
Intel Core Ultra 7 155U.

| Command | Result |
|---|---|
| `gofmt -l .` | clean |
| `go vet ./...` | clean |
| `go test ./...` | all 11 packages pass; 84 tests/sub-tests passed, 0 failed, 0 skipped (multi-process e2e ~19 s) |
| `go test -race ./...` | all 11 packages pass, no races reported |
| `go test -race -count=10 ./internal/node` | 10/10 runs pass (flakiness check) |
| Fuzzing | `FuzzReadCommand` 60 s, `FuzzReadReply` 60 s, `FuzzDecodePayload` 90 s — clean after the fix below |

## Issues found and fixed during testing and benchmarking

| Found by | Issue | Fix |
|---|---|---|
| cluster test | prefetch de-duplication marked keys even when nothing was loaded, suppressing genuine prefetches | marker only for issued remote prefetches, 1 s window |
| review | a failed WAL append was still acknowledged with OK | WAL errors propagate to the client / replicating primary |
| fuzzer | record decoder accepted overlong varints (two encodings for one record) | canonical-varint check; fuzz input kept as regression case |
| benchmark | cluster-aware client started one topology refresh per request when stale → connection floods | single-flight refresh + regression test |
| benchmark | non-interleaved runs mis-attributed thermal throttling to intelligence overhead (−22%) | interleaved, rotated rounds; medians reported |
| benchmark | prewarm benchmark could not see misses (read-through hides them) | server-side counters recorded per run |
| demo rehearsal | a 1-second burst made the Holt forecast trigger an unnecessary scale-out | forecast only counts when current load ≥ half the high watermark; regression test |
| demo rehearsal | PowerShell helper named `Cli` was shadowed by the built-in `cli` (Clear-Item) alias | renamed |
| own test review | concurrent snapshot test did not follow the apply-then-log contract | test fixed (now genuinely races snapshots with writers) |

## Not yet validated / remaining work

1. **Three-physical-PC run.** Follow the checklist in
   [TESTING.md](TESTING.md#multi-pc-validation-procedure-tier-4) and record
   the results here (date, machines, network, numbers). Everything up to the
   network boundary is tested with separate processes on loopback.
2. **Multi-PC benchmarks.** Scaling (scenario D) is not measurable on one
   machine; rerun `cpbench` from a separate client machine against the
   three-PC cluster.
3. **Adaptive TTL** has no dedicated benchmark showing a benefit; it is
   enabled by default but only acts with an origin (refresh-ahead) or under
   memory pressure (cold TTL).
4. **Prewarming** showed no end-to-end gain on the tested workload (2 ms
   origin); it is opt-in. A workload with a slower origin and more think-time
   between related reads might benefit — untested.
5. **Semantic caching** not implemented.
6. Known design limitations (split brain under partition, no auth/TLS,
   string commands only, full-mesh heartbeats) are listed in
   [GUARANTEES.md](GUARANTEES.md#known-limitations).
