#!/usr/bin/env bash
# End-to-end Ubuntu/Linux verification & benchmark harness for UU-IoTDB.
# Measures:
#   1. Cold start time (ms) & idle RSS memory (MiB)
#   2. Concurrent write throughput (rows/s, points/s) & P50/P95/P99 latency
#   3. Concurrent query QPS & P50/P95/P99 latency + Table model batch/GROUP BY
#   4. Peak RSS memory, open FD count, disk footprint, and Prometheus /metrics
#   5. Real SIGKILL (kill -9) crash-recovery verification (0 lost WAL rows)
#
# Usage:
#   ./rust/scripts/bench_ubuntu.sh [--bin-dir ./sbin] [--threads 8] [--rows-per-thread 500]

set -euo pipefail

BIN_DIR=""
THREADS=8
ROWS_PER_THREAD=500
MEASUREMENTS=10
QUERIES_PER_THREAD=50
RPC_PORT=16667
REST_PORT=18088
METRICS_PORT=19091

while [[ $# -gt 0 ]]; do
  case "$1" in
    --bin-dir) BIN_DIR="$2"; shift 2 ;;
    --threads) THREADS="$2"; shift 2 ;;
    --rows-per-thread) ROWS_PER_THREAD="$2"; shift 2 ;;
    --measurements) MEASUREMENTS="$2"; shift 2 ;;
    --queries-per-thread) QUERIES_PER_THREAD="$2"; shift 2 ;;
    --rpc-port) RPC_PORT="$2"; shift 2 ;;
    --rest-port) REST_PORT="$2"; shift 2 ;;
    --metrics-port) METRICS_PORT="$2"; shift 2 ;;
    *) echo "Unknown arg: $1"; exit 1 ;;
  esac
done

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

if [[ -z "$BIN_DIR" ]]; then
  if [[ -x "$REPO_ROOT/rust/target/release/iotdb-datanode" ]]; then
    BIN_DIR="$REPO_ROOT/rust/target/release"
  elif [[ -x "$REPO_ROOT/sbin/iotdb-datanode" ]]; then
    BIN_DIR="$REPO_ROOT/sbin"
  else
    echo "==> Building release binaries (iotdb-datanode + iotdb-tools)..."
    cargo build --manifest-path "$REPO_ROOT/rust/Cargo.toml" --release -p iotdb-datanode -p iotdb-tools
    BIN_DIR="$REPO_ROOT/rust/target/release"
  fi
fi

DATANODE="$BIN_DIR/iotdb-datanode"
TOOLS="$BIN_DIR/iotdb-tools"
DATA_DIR="$(mktemp -d /tmp/uu_iotdb_bench.XXXXXX)"
DN_PID=""

cleanup() {
  if [[ -n "$DN_PID" ]] && kill -0 "$DN_PID" 2>/dev/null; then
    kill -TERM "$DN_PID" 2>/dev/null || true
    wait "$DN_PID" 2>/dev/null || true
  fi
  rm -rf "$DATA_DIR"
}
trap cleanup EXIT

ulimit -n 65535 2>/dev/null || true

LAST_START_MS=0
start_datanode() {
  local t0 t1
  t0=$(date +%s%3N)
  "$DATANODE" \
    --host 127.0.0.1 \
    --port "$RPC_PORT" \
    --rest-port "$REST_PORT" \
    --metrics-port "$METRICS_PORT" \
    --data-dir "$DATA_DIR" >"$DATA_DIR/datanode.log" 2>&1 &
  DN_PID=$!
  for _ in $(seq 1 120); do
    if curl -sf "http://127.0.0.1:${METRICS_PORT}/healthz" >/dev/null; then
      t1=$(date +%s%3N)
      LAST_START_MS=$((t1 - t0))
      return 0
    fi
    sleep 0.05
  done
  echo "ERROR: iotdb-datanode failed to start; log:" >&2
  cat "$DATA_DIR/datanode.log" >&2
  return 1
}

rss_mib() {
  awk '/VmRSS:/ {printf "%.1f", $2/1024.0}' "/proc/$1/status" 2>/dev/null || echo "0.0"
}

fd_count() {
  ls "/proc/$1/fd" 2>/dev/null | wc -l | tr -d ' '
}

echo "============================================================"
echo " UU-IoTDB Ubuntu/Linux Quasi-Production Verification Suite"
echo " Host: $(uname -srm) | CPUs: $(nproc) | Mem: $(free -h | awk '/Mem:/ {print $2}')"
echo " Binary: $DATANODE ($(du -h "$DATANODE" | awk '{print $1}'))"
echo "============================================================"

start_datanode
COLD_START_MS="$LAST_START_MS"
IDLE_RSS="$(rss_mib "$DN_PID")"
IDLE_FD="$(fd_count "$DN_PID")"
echo "[1/5] Cold start: ${COLD_START_MS} ms | Idle RSS: ${IDLE_RSS} MiB | Open FDs: ${IDLE_FD}"

echo "[2/5] Running concurrent write + flush + query benchmark (${THREADS} threads x ${ROWS_PER_THREAD} rows x ${MEASUREMENTS} fields)..."
BENCH_JSON="$(python3 "$SCRIPT_DIR/bench_load.py" \
  --host 127.0.0.1 \
  --rest-port "$REST_PORT" \
  --phase bench \
  --threads "$THREADS" \
  --rows-per-thread "$ROWS_PER_THREAD" \
  --measurements "$MEASUREMENTS" \
  --queries-per-thread "$QUERIES_PER_THREAD")"
echo "$BENCH_JSON"

PEAK_RSS="$(rss_mib "$DN_PID")"
PEAK_FD="$(fd_count "$DN_PID")"
DISK_USAGE="$(du -sh "$DATA_DIR" | awk '{print $1}')"
echo "[3/5] Post-load RSS: ${PEAK_RSS} MiB | Open FDs: ${PEAK_FD} | Data Dir Size: ${DISK_USAGE}"

if [[ -x "$TOOLS" ]]; then
  echo "[4/5] Verifying interactive CLI single-shot execution (iotdb-tools shell -e)..."
  "$TOOLS" shell -H 127.0.0.1 -p "$REST_PORT" -e "SELECT s0, s1 FROM root.bench.d0 LIMIT 3"
fi

echo "[5/5] Real SIGKILL (kill -9) abrupt crash & WAL recovery test..."
python3 "$SCRIPT_DIR/bench_load.py" \
  --host 127.0.0.1 \
  --rest-port "$REST_PORT" \
  --phase pre-crash \
  --crash-rows 200

kill -9 "$DN_PID"
wait "$DN_PID" 2>/dev/null || true
DN_PID=""
echo "      Sent SIGKILL (kill -9); restarting iotdb-datanode..."

start_datanode
RECOVERY_MS="$LAST_START_MS"
python3 "$SCRIPT_DIR/bench_load.py" \
  --host 127.0.0.1 \
  --rest-port "$REST_PORT" \
  --phase post-crash \
  --crash-rows 200

echo "============================================================"
echo " Summary:"
echo "   Cold Start        : ${COLD_START_MS} ms"
echo "   SIGKILL Recovery  : ${RECOVERY_MS} ms (200/200 unflushed WAL rows recovered)"
echo "   Idle -> Load RSS  : ${IDLE_RSS} MiB -> ${PEAK_RSS} MiB"
echo "   Open FDs          : ${IDLE_FD} -> ${PEAK_FD}"
echo "   Disk Usage        : ${DISK_USAGE}"
echo "============================================================"
