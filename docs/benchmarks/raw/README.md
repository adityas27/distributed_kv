# Raw benchmark results

| Directory | Platform | Contents | Valid? |
|---|---|---|---|
| `out-20261205-190132/` | Linux (WSL2) | scenario A: CachePilot vs Redis 8.0.5, 3 interleaved rounds | yes |
| `20261206-005343/` | Windows | scenarios B–E, 3 interleaved rounds, with server-side counters | yes |
| `20261206-003901/` | Windows | first suite, scenarios B–F | **B and F valid; C and D invalid** (cluster-aware client refresh bug, since fixed); E lacks server-side counters |

`<run>.json` is the cpbench result (throughput, latency summary, per-second
timeline); `<run>.res.json` holds server CPU seconds, peak RSS and, for the
newer runs, server-side counter deltas over the measured window.
`cpbench -report <dir>` regenerates the tables.
