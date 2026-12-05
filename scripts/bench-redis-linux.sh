#!/usr/bin/env bash
# CachePilot vs Redis baseline on Linux (scenario A of the benchmark suite).
#
# Runs single-node CachePilot (intelligence off / monitor / active) and Redis
# (default single-threaded, and with io-threads) with the same cpbench client
# and workload, measuring server CPU (from /proc/<pid>/stat) and peak RSS
# (VmHWM). Usage:
#
#   ROUNDS=3 scripts/bench-redis-linux.sh [duration_s] [clients]
#
# Environment: CACHEPILOT, CPBENCH (binaries; built if unset), REDIS_SERVER
# (default: redis-server on PATH), LD_LIBRARY_PATH if Redis needs it.
set -euo pipefail
DUR=${1:-15}
CLIENTS=${2:-50}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT=${OUT:-$ROOT/bench-results/linux-$(date +%Y%m%d-%H%M%S)}
mkdir -p "$OUT/data"
if [[ -z "${CACHEPILOT:-}" ]]; then
  (cd "$ROOT" && go build -o bin/linux/ ./cmd/cachepilot ./cmd/cpbench)
  CACHEPILOT=$ROOT/bin/linux/cachepilot CPBENCH=$ROOT/bin/linux/cpbench
fi
REDIS_SERVER=${REDIS_SERVER:-redis-server}
TICK=$(getconf CLK_TCK)

{
  echo "timestamp: $(date -Is)"; echo "kernel: $(uname -sr)"
  echo "cpu: $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2-)"; echo "nproc: $(nproc)"
  echo "mem: $(free -g | awk '/Mem/{print $2" GiB"}')"; echo "redis: $($REDIS_SERVER --version)"
  echo "duration_s: $DUR clients: $CLIENTS"
  echo "note: client and server on the same machine (loopback)"
} > "$OUT/environment.txt"

cpu_ticks() { awk '{print $14+$15}' "/proc/$1/stat"; }
peak_mib() { awk '/VmHWM/{printf "%.1f", $2/1024}' "/proc/$1/status"; }
wait_port() { for _ in $(seq 100); do (exec 3<>/dev/tcp/127.0.0.1/$1) 2>/dev/null && return 0; sleep 0.1; done; echo "port $1 not open" >&2; exit 1; }

PID=""
stop() { [[ -n "$PID" ]] && kill -9 "$PID" 2>/dev/null; wait "$PID" 2>/dev/null || true; PID=""; sleep 0.5; }
trap stop EXIT

run() { # name addr workload...
  local name=$1 addr=$2; shift 2
  "$CPBENCH" -addrs "$addr" -clients "$CLIENTS" "$@" -preload-only >/dev/null 2>&1
  local c0 t0 c1 t1
  c0=$(cpu_ticks "$PID"); t0=$(date +%s.%N)
  "$CPBENCH" -addrs "$addr" -clients "$CLIENTS" -duration "${DUR}s" "$@" -preload=false -name "$name" -json "$OUT/$name.json" 2>/dev/null | grep -E "throughput|latency|hit"
  c1=$(cpu_ticks "$PID"); t1=$(date +%s.%N)
  awk -v c="$((c1 - c0))" -v hz="$TICK" -v t0="$t0" -v t1="$t1" -v rss="$(peak_mib "$PID")" \
    'BEGIN{printf "{\"cpu_seconds\": %.2f, \"wall_seconds\": %.2f, \"peak_rss_mib\": %s, \"processes\": 1}\n", c/hz, t1-t0, rss}' > "$OUT/$name.res.json"
}

ROUNDS=${ROUNDS:-3}
W=(-dist zipf -read 0.9 -keys 100000 -value 128)
WW=(-dist uniform -read 0.5 -keys 100000 -value 128)
start_cp() { # tag intelligence-mode [extra flags]
  local tag=$1 mode=$2; shift 2
  rm -rf "$OUT/data/cp-$tag"
  "$CACHEPILOT" --id solo --data-dir "$OUT/data/cp-$tag" --bind 127.0.0.1 --advertise 127.0.0.1     --client-port 7401 --cluster-port 7501 --http-port 7601 --intelligence "$mode" --log-level warn "$@" > "$OUT/cp-$tag.log" 2>&1 & PID=$!
  wait_port 7401
}
start_redis() { # io-threads [extra flags]
  local threads=$1; shift
  rm -f "$OUT"/data/*.aof "$OUT"/data/appendonlydir -r 2>/dev/null || true
  "$REDIS_SERVER" --port 7490 --save "" --io-threads "$threads" --dir "$OUT/data" "$@" > "$OUT/redis.log" 2>&1 & PID=$!
  wait_port 7490
}
# Configurations are interleaved within each round (and the order rotates
# between rounds) so that CPU thermal throttling or background noise does not
# systematically favour whichever configuration runs first.
CONFIGS=(cp-off cp-monitor cp-active redis-1 redis-4 cp-wal redis-aof)
for r in $(seq 1 "$ROUNDS"); do
  n=${#CONFIGS[@]}; shift_by=$(( (r - 1) * 3 % n ))
  for i in $(seq 0 $((n - 1))); do
    c=${CONFIGS[$(( (i + shift_by) % n ))]}
    echo "== round $r: $c"
    case $c in
      cp-off|cp-monitor|cp-active) start_cp "${c#cp-}" "${c#cp-}" --no-persistence; run "A1-cachepilot-intel-${c#cp-}-r$r" 127.0.0.1:7401 "${W[@]}" ;;
      redis-1|redis-4) start_redis "${c#redis-}" --appendonly no; run "A1-redis-iothreads-${c#redis-}-r$r" 127.0.0.1:7490 "${W[@]}" ;;
      cp-wal) start_cp wal off; run "A2-cachepilot-wal-everysec-r$r" 127.0.0.1:7401 "${WW[@]}" ;;
      redis-aof) start_redis 4 --appendonly yes --appendfsync everysec; run "A2-redis-aof-everysec-iothreads-4-r$r" 127.0.0.1:7490 "${WW[@]}" ;;
    esac
    stop
  done
done

echo; echo "results in $OUT"; echo
"$CPBENCH" -report "$OUT" | tee "$OUT/summary.md"
