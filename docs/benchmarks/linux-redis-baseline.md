### Individual runs

| Run | ops/s | GET p50 µs | GET p95 µs | GET p99 µs | SET p99 µs | hit ratio | server CPU (cores) | peak RSS MiB | errors |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A1-cachepilot-intel-active-r1 | 88720 | 446 | 1693 | 2726 | 2479 | 100.0% | 3.68 | 93 | 0 |
| A1-cachepilot-intel-active-r2 | 79245 | 446 | 1862 | 2999 | 2999 | 100.0% | 3.74 | 91 | 0 |
| A1-cachepilot-intel-active-r3 | 95162 | 405 | 1539 | 2479 | 2479 | 100.0% | 3.67 | 98 | 0 |
| A1-cachepilot-intel-monitor-r1 | 82883 | 446 | 1693 | 2726 | 2726 | 100.0% | 3.74 | 91 | 0 |
| A1-cachepilot-intel-monitor-r2 | 59622 | 490 | 2479 | 7072 | 7072 | 100.0% | 3.97 | 89 | 0 |
| A1-cachepilot-intel-monitor-r3 | 90365 | 405 | 1539 | 2479 | 2479 | 100.0% | 3.69 | 95 | 0 |
| A1-cachepilot-intel-off-r1 | 71484 | 490 | 1862 | 3992 | 3992 | 100.0% | 3.86 | 75 | 0 |
| A1-cachepilot-intel-off-r2 | 82718 | 446 | 1693 | 2999 | 2999 | 100.0% | 3.53 | 73 | 0 |
| A1-cachepilot-intel-off-r3 | 95977 | 405 | 1539 | 2479 | 2479 | 100.0% | 3.49 | 74 | 0 |
| A1-redis-iothreads-1-r1 | 66536 | 653 | 1862 | 3629 | 3629 | 100.0% | 0.87 | 38 | 0 |
| A1-redis-iothreads-1-r2 | 79711 | 539 | 1539 | 2999 | 2999 | 100.0% | 0.88 | 38 | 0 |
| A1-redis-iothreads-1-r3 | 59964 | 653 | 2048 | 3992 | 3992 | 100.0% | 0.87 | 38 | 0 |
| A1-redis-iothreads-4-r1 | 57451 | 718 | 2048 | 3992 | 3992 | 100.0% | 1.87 | 41 | 0 |
| A1-redis-iothreads-4-r2 | 55666 | 718 | 2253 | 4391 | 3992 | 100.0% | 1.88 | 41 | 0 |
| A1-redis-iothreads-4-r3 | 70561 | 593 | 1693 | 3299 | 3299 | 100.0% | 1.93 | 41 | 0 |
| A2-cachepilot-wal-everysec-r1 | 85232 | 446 | 1539 | 2479 | 2479 | 100.0% | 3.79 | 77 | 0 |
| A2-cachepilot-wal-everysec-r2 | 65338 | 490 | 2048 | 3992 | 4830 | 100.0% | 3.97 | 78 | 0 |
| A2-cachepilot-wal-everysec-r3 | 74075 | 490 | 1693 | 2999 | 2999 | 100.0% | 3.87 | 79 | 0 |
| A2-redis-aof-everysec-iothreads-4-r1 | 50950 | 790 | 2253 | 4830 | 4830 | 100.0% | 1.87 | 55 | 0 |
| A2-redis-aof-everysec-iothreads-4-r2 | 69151 | 593 | 1693 | 3299 | 3299 | 100.0% | 1.98 | 55 | 0 |
| A2-redis-aof-everysec-iothreads-4-r3 | 62202 | 718 | 1862 | 3299 | 3299 | 100.0% | 1.98 | 55 | 0 |

### Median of rounds

| Config | rounds | median ops/s | min–max ops/s | GET p50 µs | GET p99 µs | server CPU (cores) | ops per CPU-second | peak RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A1-cachepilot-intel-active | 3 | 88720 | 79245–95162 | 446 | 2726 | 3.68 | 24109 | 93 |
| A1-cachepilot-intel-monitor | 3 | 82883 | 59622–90365 | 446 | 2726 | 3.74 | 22161 | 91 |
| A1-cachepilot-intel-off | 3 | 82718 | 71484–95977 | 446 | 2999 | 3.53 | 23433 | 74 |
| A1-redis-iothreads-1 | 3 | 66536 | 59964–79711 | 653 | 3629 | 0.87 | 76478 | 38 |
| A1-redis-iothreads-4 | 3 | 57451 | 55666–70561 | 718 | 3992 | 1.88 | 30559 | 41 |
| A2-cachepilot-wal-everysec | 3 | 74075 | 65338–85232 | 490 | 2999 | 3.87 | 19141 | 78 |
| A2-redis-aof-everysec-iothreads-4 | 3 | 62202 | 50950–69151 | 718 | 3299 | 1.98 | 31415 | 55 |
