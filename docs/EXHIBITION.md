# Exhibition demonstration guide

Two ways to run the demo:

* **One PC** (rehearsal or fallback): four local processes + a simulated
  origin database. Fully scripted: `.\scripts\demo.ps1`.
* **Three PCs** (the real thing): one node per PC, optional 4th PC as standby.
  Same script with `-External`, with the failure steps done by hand (pulling a
  cable is the most convincing failure).

Keep the dashboard (`http://<any node>:7201/`) on a big screen the whole
time; every step below is visible there.

## Before the visitors arrive

1. Build: `go build -o bin\ ./cmd/...` (or copy prebuilt binaries).
2. Multi-PC: follow [DEPLOYMENT.md §3](DEPLOYMENT.md#3-three-pcs-on-a-lan);
   check `cpctl -a <A>:7001 status` shows three alive nodes.
3. Rehearse once with `.\scripts\demo.ps1 -NoPause` on one PC.
4. Have `docs/BENCHMARKS.md` open for the performance discussion.
5. Use wired Ethernet if at all possible; exhibition Wi-Fi is often congested
   and can make nodes flap between alive and suspect. If Wi-Fi is unavoidable,
   raise `suspect_timeout`/`dead_timeout` to 4s/10s.

## The demo, step by step

| # | What you do | What visitors see | Talking point |
|---|---|---|---|
| 1 | `cpctl status` | 3 nodes alive, ring ownership ~33% each | Consistent hashing with 128 virtual nodes spreads keys evenly; nodes found each other through seed addresses. |
| 2 | write 20 keys via node1, read via node3 | values come back from another PC; key counts sum to 40 | Any node accepts any request and forwards it to the key's primary; every key is on 2 PCs. |
| 3 | `cpctl hot -n 60000 product:42` on node1 | dashboard: `product:42` appears as hot; decision "hot-key … replicated to all active nodes"; node1's *hot-local* counter climbs | Intelligence detects heavy hitters with a Space-Saving sketch, sums every node's report, and copies the hot key everywhere so no node has to forward it. |
| 4 | kill node2 (pull its cable on the multi-PC setup) | node2 goes suspect → dead in ~5 s; ring shrinks; all keys still readable; key counts recover to 2 copies | Heartbeat-based failure detection; replicas take over; re-replication restores the replication factor. |
| 5 | update `user:7`, restart / reconnect node2 | node2 alive again; `GET user:7` via node2 shows the new value | Node2 recovered from its write-ahead log and received the writes (and deletes) it missed. |
| 6 | heavy load with `cpbench` (script does this) | autoscale panel: utilisation and *forecast* rise; leader activates standby node4 (cheapest); ownership bar gains a 4th colour; later the most expensive node returns to standby | Predictive (Holt trend forecast), cost-aware autoscaling of pre-started standby nodes; rebalancing moves the hottest keys first. |
| 7 | session workload (profile → orders → cart → recs) | `prefetch_loaded` / `prefetch_hits` grow | A Markov model learns access sequences; likely next keys are fetched from the slow origin before they are requested. |
| 8 | show BENCHMARKS.md | tables for intelligence off / monitor / active and Redis | Intelligence costs little on the hot path because it only samples into a non-blocking queue; where it helps (hot keys, prewarming) the gain is measured, not claimed. |

## Things that can go wrong, and what to do

| Problem | Fix |
|---|---|
| A node never joins | Firewall on *that* PC, or wrong `advertise_addr`. `cpctl status` on each PC shows who sees whom. |
| Port already in use | A previous run is still alive: `.\scripts\local-cluster.ps1 stop` or kill `cachepilot.exe`. |
| Hot key not detected | Reads must exceed `hot_keys.threshold_ops` cluster-wide (500/s in `configs/local`, 1000/s in the LAN configs); use more `-c` connections. |
| Autoscaling does not trigger | Load must exceed 80% of `active nodes × target_ops_per_node` for 3 s; lower `target_ops_per_node` for slower PCs. Check the autoscale panel. |
| Dashboard empty | It is served by every node: try another node's `:7201`. |

## Resetting between demos

```powershell
.\scripts\local-cluster.ps1 clean     # one PC
# multi-PC: stop each node and delete its data directory, then start again
```
