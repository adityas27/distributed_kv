### Individual runs

| Run | ops/s | GET p50 µs | GET p95 µs | GET p99 µs | SET p99 µs | hit ratio | server CPU (cores) | peak RSS MiB | errors |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| B-hotkey-3node-intel-active-r1 | 36264 | 1272 | 2999 | 3992 | 6429 | 100.0% | 5.90 | 261 | 0 |
| B-hotkey-3node-intel-active-r2 | 23912 | 1862 | 4830 | 6429 | 10354 | 100.0% | 4.48 | 254 | 0 |
| B-hotkey-3node-intel-active-r3 | 24024 | 1862 | 4830 | 7072 | 11389 | 100.0% | 4.35 | 252 | 0 |
| B-hotkey-3node-intel-off-r1 | 28585 | 1693 | 3299 | 4391 | 5844 | 100.0% | 5.36 | 245 | 0 |
| B-hotkey-3node-intel-off-r2 | 19655 | 2253 | 5844 | 9412 | 13781 | 100.0% | 4.80 | 236 | 0 |
| B-hotkey-3node-intel-off-r3 | 15639 | 2999 | 6429 | 9412 | 13781 | 100.0% | 3.34 | 226 | 0 |
| C-rf1-writeheavy-3node-r1 | 28585 | 1399 | 4830 | 9412 | 9412 | 100.0% | 2.87 | 156 | 0 |
| C-rf1-writeheavy-3node-r2 | 41905 | 1156 | 2479 | 3629 | 3629 | 100.0% | 4.10 | 155 | 0 |
| C-rf1-writeheavy-3node-r3 | 42526 | 1156 | 2479 | 3629 | 3629 | 100.0% | 3.96 | 156 | 0 |
| C-rf2-async-writeheavy-3node-r1 | 28008 | 1693 | 3992 | 5313 | 5313 | 100.0% | 4.87 | 242 | 0 |
| C-rf2-async-writeheavy-3node-r2 | 31496 | 1539 | 3299 | 4830 | 4830 | 100.0% | 4.90 | 245 | 0 |
| C-rf2-async-writeheavy-3node-r3 | 32476 | 1539 | 3299 | 4830 | 4830 | 100.0% | 4.86 | 246 | 0 |
| C-rf2-sync-writeheavy-3node-r1 | 21877 | 1156 | 2479 | 3299 | 6429 | 100.0% | 5.12 | 241 | 0 |
| C-rf2-sync-writeheavy-3node-r2 | 24011 | 1051 | 2253 | 2999 | 5844 | 100.0% | 5.39 | 242 | 0 |
| C-rf2-sync-writeheavy-3node-r3 | 22938 | 1051 | 2253 | 3299 | 5844 | 100.0% | 5.50 | 241 | 0 |
| D-scaling-1node-rf1-r1 | 42248 | 1156 | 2479 | 4830 | 4830 | 100.0% | 3.40 | 92 | 0 |
| D-scaling-1node-rf1-r2 | 45789 | 1051 | 2479 | 3992 | 3992 | 100.0% | 3.80 | 92 | 0 |
| D-scaling-1node-rf1-r3 | 48874 | 1051 | 2048 | 2999 | 2726 | 100.0% | 3.72 | 88 | 0 |
| D-scaling-3node-rf1-r1 | 40236 | 1156 | 2726 | 4830 | 4830 | 100.0% | 3.52 | 152 | 0 |
| D-scaling-3node-rf1-r2 | 38313 | 1156 | 2999 | 4830 | 4830 | 100.0% | 3.71 | 150 | 0 |
| D-scaling-3node-rf1-r3 | 43398 | 1156 | 2479 | 3629 | 3629 | 100.0% | 3.66 | 154 | 0 |
| E-prewarm-origin-intel-active-r1 | 29887 | 593 | 3992 | 5313 | – | 100.0% | 3.55 | 85 | 0 |
| E-prewarm-origin-intel-active-r2 | 29952 | 593 | 3992 | 5313 | – | 100.0% | 3.78 | 84 | 0 |
| E-prewarm-origin-intel-active-r3 | 34361 | 539 | 3629 | 4391 | – | 100.0% | 3.64 | 88 | 0 |
| E-prewarm-origin-intel-off-r1 | 29096 | 593 | 4391 | 5313 | – | 100.0% | 3.38 | 58 | 0 |
| E-prewarm-origin-intel-off-r2 | 35104 | 539 | 3629 | 4391 | – | 100.0% | 3.73 | 61 | 0 |
| E-prewarm-origin-intel-off-r3 | 34848 | 539 | 3629 | 4391 | – | 100.0% | 3.65 | 62 | 0 |

### Median of rounds

| Config | rounds | median ops/s | min–max ops/s | GET p50 µs | GET p99 µs | server CPU (cores) | ops per CPU-second | peak RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| B-hotkey-3node-intel-active | 3 | 24024 | 23912–36264 | 1862 | 6429 | 4.48 | 5363 | 254 |
| B-hotkey-3node-intel-off | 3 | 19655 | 15639–28585 | 2253 | 9412 | 4.80 | 4095 | 236 |
| C-rf1-writeheavy-3node | 3 | 41905 | 28585–42526 | 1156 | 3629 | 3.96 | 10582 | 156 |
| C-rf2-async-writeheavy-3node | 3 | 31496 | 28008–32476 | 1539 | 4830 | 4.87 | 6467 | 245 |
| C-rf2-sync-writeheavy-3node | 3 | 22938 | 21877–24011 | 1051 | 3299 | 5.39 | 4256 | 241 |
| D-scaling-1node-rf1 | 3 | 45789 | 42248–48874 | 1051 | 3992 | 3.72 | 12309 | 92 |
| D-scaling-3node-rf1 | 3 | 40236 | 38313–43398 | 1156 | 4830 | 3.66 | 10993 | 152 |
| E-prewarm-origin-intel-active | 3 | 29952 | 29887–34361 | 593 | 5313 | 3.64 | 8229 | 85 |
| E-prewarm-origin-intel-off | 3 | 34848 | 29096–35104 | 539 | 4391 | 3.65 | 9547 | 61 |

### Server-side counters during the measured run (median of rounds)

| Config | engine hit ratio | origin fetches | prefetched | prefetch hits | forwarded | hot-key local reads |
|---|---:|---:|---:|---:|---:|---:|
| B-hotkey-3node-intel-active | 100.0% | 0 | 0 | 0 | 164538 | 128694 |
| B-hotkey-3node-intel-off | 100.0% | 0 | 0 | 0 | 229907 | 0 |
| C-rf1-writeheavy-3node | 100.0% | 0 | 0 | 0 | 0 | 0 |
| C-rf2-async-writeheavy-3node | 100.0% | 0 | 0 | 0 | 0 | 0 |
| C-rf2-sync-writeheavy-3node | 100.0% | 0 | 0 | 0 | 0 | 0 |
| D-scaling-1node-rf1 | 100.0% | 0 | 0 | 0 | 0 | 0 |
| D-scaling-3node-rf1 | 100.0% | 0 | 0 | 0 | 0 | 0 |
| E-prewarm-origin-intel-active | 83.0% | 83070 | 15976 | 11450 | 0 | 0 |
| E-prewarm-origin-intel-off | 83.8% | 90897 | 0 | 0 | 0 | 0 |
