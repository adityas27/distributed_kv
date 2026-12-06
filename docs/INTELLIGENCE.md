# The intelligence layer

The intelligence layer (`internal/intelligence`) observes the workload and
tunes the cluster. It is deliberately built from small, well-understood
statistical models rather than heavyweight ML: each one is cheap enough to
run on every node every second, explainable on the dashboard, and justified
by a measurement (see [BENCHMARKS.md](BENCHMARKS.md)).

Measured on one laptop: hot-key replica allocation gave about +20–35%
throughput and −28% forwarding on a skewed 3-node workload; adaptive
eviction gained 15 hit-ratio points over LRU under scan pollution (and tied
elsewhere); prewarming did not produce an end-to-end gain and is therefore
opt-in; the layer adds ~20–45 ns per request.

## Staying off the hot path

* `mode: off` — the request path does not call the layer at all.
* `mode: monitor` — requests are *sampled* (`sample_rate`, default 25%) and
  pushed into a 65,536-slot channel with a **non-blocking** send. If the
  analyser falls behind, events are dropped and counted (`dropped` on the
  dashboard); a GET or SET never waits for it. Decisions are computed and
  logged as *advice* but not executed.
* `mode: active` — as monitor, and decisions are executed through the node's
  `Actuator` interface (asynchronously where they involve I/O).

All analysis runs on one goroutine per node, once per `window` (1 s).
The cache works identically if the layer is off, and a problem inside the
layer (e.g. a slow origin during prefetch) cannot block requests: every
action is bounded (prefetch concurrency, queue sizes, timeouts).

## Components

### Workload monitoring
Per node: request rates (EWMA meters), hit ratio, CPU (Go runtime metrics),
memory, forwarded requests. Gossiped in heartbeats, so every node — and the
dashboard — sees the whole cluster.

### Hot-key detection (Space-Saving)
Each window, sampled keys feed a **Space-Saving** heavy-hitter sketch
(capacity 8×`top_k`). It guarantees that any key with more than 1/capacity
of the traffic is tracked, with a bounded overestimate; we use the
*guaranteed* count (count − error) so a key is never promoted on
overestimation. Counts are rescaled by `1/sample_rate` to ops/s. Each node's
top-K is gossiped; every node sums the reports into a **cluster-wide rate**
per key — important because a hot key served locally on every node no longer
looks hot to its primary alone.

### Hot-key prediction (Holt's linear trend)
Each tracked key has a **Holt double-exponential-smoothing** model
(α = 0.5, β = 0.3) of its cluster-wide rate. A key enters the hot set when its
current rate *or* its forecast 3 windows ahead (after ≥3 observations)
exceeds `threshold_ops`; it leaves when both drop below half the threshold
(hysteresis prevents flapping). Promotion on forecast is marked *predicted*
on the dashboard.

### Automatic replica allocation
When a key becomes hot, its primary pushes the current value to **every**
active node, and replicates all writes of that key to every node for as long
as it is hot plus a grace period of 5 windows. Every node then serves reads
of the key locally instead of forwarding to the primary. When the key cools,
non-owner nodes drop their extra copy. Measured effect: fewer forwarding hops
and lower latency for skewed workloads (scenario B).

### Predictive prewarming (Markov successor model)
Each connection remembers the last key it read; sampled (previous, current)
pairs train a bounded **first-order Markov model** (≤100k source keys, ≤8
successors each, halved every 60 windows so it adapts). When a key is read,
successors with P(next | key) ≥ `min_confidence` (seen ≥3 times) are
prefetched from the origin on their primary, with bounded concurrency and
de-duplication. Requires `origin.url`. **Opt-in** (`prewarm.enabled`): in our
benchmark 72% of prefetched keys were later read, but there was no
end-to-end gain (BENCHMARKS.md, scenario E), so it is off by default. Rebalancing also migrates keys
most-recently-used first, so a node that joins is warmed with the data
most likely to be read next.

### Adaptive TTL
* **Refresh-ahead**: hot keys owned by this node whose TTL ends within two
  windows are re-fetched from the origin and re-cached, so popular keys never
  expire into a miss storm.
* **Cold TTL**: under memory pressure (`memory_pressure`, default 85%), keys
  without a TTL that have been idle for `idle_after` get `cold_ttl`, freeing
  memory gradually instead of relying on eviction alone.

### Intelligent eviction
The engine's `adaptive` policy scores entries with **LRFU** (access frequency
decayed exponentially with a 30 s half-life — a continuum between LRU and
LFU) and avoids evicting keys the intelligence layer reports as hot or
predicted-hot.

### Predictive, cost-aware autoscaling
Runs on the leader only. Cluster load (sum of members' ops/s) is forecast
`horizon` ahead with Holt smoothing; utilisation =
max(current, forecast) ÷ (active nodes × `target_ops_per_node`).

* Above `high_watermark` (or memory above `memory_high`) for 3 windows →
  activate the **cheapest** standby node (`cost_per_hour`); if none, run
  `scale_out_command` if configured; otherwise record a recommendation.
* Below `low_watermark` for 6 windows → return the **most expensive** active
  node (never the leader, never below `min_nodes`) to standby; its data is
  handed off by the rebalancer.
* A `cooldown` separates actions. Cluster cost per hour is shown on the
  dashboard.

Newly started *active* nodes are incorporated immediately (join → rebalance);
*standby* nodes are incorporated when the forecast says capacity is needed.

## Semantic caching

Not implemented. It was listed as an optional extension after the core is
stable; the core, testing and benchmarking took priority.
