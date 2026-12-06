#!/usr/bin/env bash
# Start / stop a local multi-process CachePilot cluster (Linux / macOS).
#   scripts/local-cluster.sh start [--standby]
#   scripts/local-cluster.sh kill node2 | restart node2 | status | stop | clean
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"
LOGS=data/local/logs
PIDS=data/local/pids
mkdir -p "$LOGS" "$PIDS"

build() { go build -o bin/ ./cmd/...; }
start_node() {
  ./bin/cachepilot --config "configs/local/$1.yaml" ${ORIGIN:+--origin "$ORIGIN"} >"$LOGS/$1.out.log" 2>"$LOGS/$1.log" &
  echo $! >"$PIDS/$1.pid"
  n=${1#node}
  echo "started $1 (pid $!)  client 127.0.0.1:700$n  dashboard http://127.0.0.1:720$n/"
}
stop_node() {
  if [[ -f "$PIDS/$1.pid" ]]; then kill -9 "$(cat "$PIDS/$1.pid")" 2>/dev/null || true; rm -f "$PIDS/$1.pid"; echo "killed $1"; fi
}
nodes() { for f in "$PIDS"/*.pid; do [[ -e $f ]] && basename "$f" .pid; done; }

case "${1:-start}" in
  start)
    build
    ids=(node1 node2 node3)
    [[ "${2:-}" == "--standby" ]] && ids+=(node4)
    for id in "${ids[@]}"; do start_node "$id"; done
    sleep 2; echo; echo "dashboard: http://127.0.0.1:7201/   or: ./bin/cpctl top" ;;
  kill) stop_node "$2" ;;
  restart) build; stop_node "$2"; start_node "$2" ;;
  stop) for id in $(nodes); do stop_node "$id"; done ;;
  clean) for id in $(nodes); do stop_node "$id"; done; rm -rf data/local; echo "removed data/local" ;;
  status) for id in $(nodes); do echo "$id pid $(cat "$PIDS/$id.pid")"; done; ./bin/cpctl -a 127.0.0.1:7001 status ;;
  *) echo "usage: $0 start [--standby] | kill <node> | restart <node> | status | stop | clean"; exit 1 ;;
esac
