#!/usr/bin/env bash
# One-click 6-process 3C3D UU-IoTDB cluster launcher for Linux / macOS / ARM64 / RISC-V 64.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
BIN="${BIN_DIR:-$ROOT/sbin}"
[ -x "$BIN/iotdb-datanode" ] || BIN="$ROOT/target/release"
DATA="$ROOT/cluster_3c3d_data"
mkdir -p "$DATA"

PEERS="1=127.0.0.1:10721,2=127.0.0.1:10722,3=127.0.0.1:10723"
PIDS=()

cleanup() {
  echo "Stopping 3C3D cluster..."
  for pid in "${PIDS[@]}"; do
    kill "$pid" 2>/dev/null || true
  done
}
trap cleanup EXIT INT TERM

for i in 1 2 3; do
  "$BIN/iotdb-confignode" \
    --node-id "$i" --host 127.0.0.1 --control-port "$((10710 + i))" --consensus-port "$((10720 + i))" \
    --data-dir "$DATA/cn$i" --peers "$PEERS" >"$DATA/cn$i.log" 2>&1 &
  PIDS+=($!)
done
sleep 1

for i in 1 2 3; do
  "$BIN/iotdb-datanode" \
    --host 127.0.0.1 --port "$((6666 + i))" --rest-port "$((18079 + i))" \
    --internal-port "$((10730 + i))" --data-consensus-port "$((10760 + i))" --metrics-port "$((9090 + i))" \
    --seed-config-node 127.0.0.1:10711 --data-dir "$DATA/dn$i" >"$DATA/dn$i.log" 2>&1 &
  PIDS+=($!)
done
sleep 2

echo "Checking /readyz on all 3 DataNodes:"
for port in 9091 9092 9093; do
  echo "  :$port -> $(curl -s http://127.0.0.1:$port/readyz)"
done
echo "3C3D cluster is running (Ctrl+C to stop)."
wait
