Scenario F only (scenarios C/D in this run were invalidated by the cluster-client refresh bug and were re-run; see windows-scenarios-B-E.md).

| Run | ops/s | GET p50 µs | GET p95 µs | GET p99 µs | SET p99 µs | hit ratio | server CPU (cores) | peak RSS MiB | errors |
| F-adaptive-shifting-12MB-r1 | 53348 | 869 | 2048 | 2479 | – | 84.0% | 4.83 | 82 | 0 |
| F-adaptive-shifting-12MB-r2 | 40055 | 1156 | 2726 | 3992 | – | 83.5% | 3.89 | 81 | 0 |
| F-adaptive-shifting-12MB-r3 | 27901 | 1539 | 4391 | 7779 | – | 81.9% | 2.87 | 70 | 0 |
| F-lfu-shifting-12MB-r1 | 51341 | 956 | 2048 | 2726 | – | 84.2% | 4.66 | 60 | 0 |
| F-lfu-shifting-12MB-r2 | 38342 | 1156 | 2999 | 4830 | – | 83.7% | 3.62 | 58 | 0 |
| F-lfu-shifting-12MB-r3 | 36263 | 1272 | 2999 | 4830 | – | 82.8% | 3.36 | 59 | 0 |
| F-lru-shifting-12MB-r1 | 44607 | 1051 | 2479 | 3299 | – | 84.1% | 4.20 | 58 | 0 |
| F-lru-shifting-12MB-r2 | 37429 | 1272 | 2999 | 4391 | – | 83.6% | 3.60 | 58 | 0 |
| F-lru-shifting-12MB-r3 | 35445 | 1272 | 3299 | 5313 | – | 83.4% | 3.39 | 60 | 0 |
| Config | rounds | median ops/s | min–max ops/s | GET p50 µs | GET p99 µs | server CPU (cores) | ops per CPU-second | peak RSS MiB |
| F-adaptive-shifting-12MB | 3 | 40055 | 27901–53348 | 1156 | 3992 | 3.89 | 10297 | 81 |
| F-lfu-shifting-12MB | 3 | 38342 | 36263–51341 | 1156 | 4830 | 3.62 | 10592 | 59 |
| F-lru-shifting-12MB | 3 | 37429 | 35445–44607 | 1272 | 4391 | 3.60 | 10397 | 58 |
