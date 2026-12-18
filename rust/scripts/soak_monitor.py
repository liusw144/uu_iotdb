#!/usr/bin/env python3
"""
Long-term Soak Test & Observability Sampler for UU-IoTDB (designed for 1h - 72h runs).

Continuously drives mixed sequential + out-of-order writes and range/aggregate queries while
periodically sampling Prometheus `/metrics` (and optional OS PID RSS/FD on Linux) into a CSV
timeseries log for leak/jitter analysis.

Usage:
  python3 rust/scripts/soak_monitor.py --host 127.0.0.1 --rest-port 18080 --metrics-port 9091 \
    --duration-secs 86400 --sample-interval-secs 60 --csv soak_24h.csv [--pid <datanode_pid>]
"""

import argparse
import base64
import csv
import http.client
import json
import math
import os
import sys
import threading
import time
from typing import Dict, List


def make_headers(user: str, password: str) -> dict:
    tok = base64.b64encode(f"{user}:{password}".encode()).decode()
    return {
        "Authorization": f"Basic {tok}",
        "Content-Type": "application/json",
        "Connection": "keep-alive",
    }


def scrape_metrics(host: str, port: int) -> Dict[str, str]:
    out: Dict[str, str] = {}
    conn = http.client.HTTPConnection(host, port, timeout=5)
    try:
        conn.request("GET", "/metrics")
        resp = conn.getresponse()
        text = resp.read().decode("utf-8", errors="replace")
        for line in text.splitlines():
            if not line or line.startswith("#"):
                continue
            parts = line.split()
            if len(parts) == 2:
                out[parts[0]] = parts[1]
    finally:
        conn.close()
    return out


def sample_linux_proc(pid: int) -> tuple:
    rss_mib = 0.0
    fds = 0
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    rss_mib = round(int(line.split()[1]) / 1024.0, 2)
                    break
        fds = len(os.listdir(f"/proc/{pid}/fd"))
    except OSError:
        pass
    return rss_mib, fds


def percentile(vals: List[float], pct: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, math.ceil(len(s) * pct / 100.0) - 1))
    return round(s[idx], 2)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--rest-port", type=int, default=18080)
    ap.add_argument("--metrics-port", type=int, default=9091)
    ap.add_argument("--user", default="root")
    ap.add_argument("--password", default="root")
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--devices", type=int, default=32, help="Device count in --mixed-workload mode")
    ap.add_argument(
        "--mixed-workload",
        action="store_true",
        help="Drive batch Tablet inserts across multiple devices + ASC LIMIT / DESC LIMIT / AGG queries",
    )
    ap.add_argument("--duration-secs", type=int, default=3600)
    ap.add_argument("--sample-interval-secs", type=int, default=30)
    ap.add_argument("--csv", default="soak_report.csv")
    ap.add_argument("--pid", type=int, default=0, help="Optional Linux DataNode PID for /proc RSS & FD sampling")
    args = ap.parse_args()

    headers = make_headers(args.user, args.password)
    setup_conn = http.client.HTTPConnection(args.host, args.rest_port, timeout=10)
    try:
        setup_conn.request(
            "POST",
            "/rest/v2/nonQuery",
            body=json.dumps({"sql": "CREATE DATABASE root.soak_long"}),
            headers=headers,
        )
        setup_conn.getresponse().read()
    finally:
        setup_conn.close()

    stop_ev = threading.Event()
    lock = threading.Lock()
    window_write_lats: List[float] = []
    window_query_lats: List[float] = []
    counters = {"writes_ok": 0, "queries_ok": 0, "errors": 0}

    def post_keepalive(conn_box: list, path: str, payload: dict) -> tuple:
        body = json.dumps(payload)
        t0 = time.perf_counter()
        for attempt in range(2):
            try:
                conn_box[0].request("POST", path, body=body, headers=headers)
                r = conn_box[0].getresponse()
                raw = r.read().decode("utf-8", errors="replace")
                return r.status, raw, (time.perf_counter() - t0) * 1000.0
            except (
                http.client.RemoteDisconnected,
                http.client.CannotSendRequest,
                http.client.BadStatusLine,
                ConnectionAbortedError,
                ConnectionResetError,
                BrokenPipeError,
            ):
                conn_box[0].close()
                conn_box[0] = http.client.HTTPConnection(args.host, args.rest_port, timeout=15)
                if attempt == 1:
                    raise
        raise RuntimeError("unreachable")

    def worker(wid: int) -> None:
        conn_box = [http.client.HTTPConnection(args.host, args.rest_port, timeout=15)]
        seq = 0
        devs_per_worker = max(1, args.devices // max(1, args.threads))
        while not stop_ev.is_set():
            seq += 1
            if args.mixed_workload:
                dev_idx = wid * devs_per_worker + (seq % devs_per_worker)
                dev = f"root.soak_long.d{dev_idx}"
                base_ts = (seq - 3) * 20_000 if (seq > 5 and seq % 5 == 0) else seq * 20_000
                batch_n = 20
                timestamps = [base_ts + i * 1000 for i in range(batch_n)]
                temp_col = [round(20.0 + ((seq + i) % 50) * 0.2, 2) for i in range(batch_n)]
                hum_col = [round(55.0 + ((seq + i) % 20) * 0.1, 2) for i in range(batch_n)]
                payload = {
                    "device": dev,
                    "timestamps": timestamps,
                    "measurements": ["temp", "hum"],
                    "data_types": ["DOUBLE", "DOUBLE"],
                    "values": [temp_col, hum_col],
                    "is_aligned": False,
                }
                path = "/rest/v2/insertTablet"
            else:
                dev = f"root.soak_long.d{wid}"
                # Mix 80% sequential + 20% out-of-order writes
                ts = (seq - 5) * 1000 if (seq > 10 and seq % 5 == 0) else seq * 1000
                sql = f"INSERT INTO {dev}(timestamp, temp, hum) VALUES ({ts}, {20.0 + (seq % 50) * 0.2:.2f}, {55.0 + (seq % 20) * 0.1:.2f})"
                payload = {"sql": sql}
                path = "/rest/v2/nonQuery"
            try:
                status, body, dt = post_keepalive(conn_box, path, payload)
                with lock:
                    if status == 200 and '"code":200' in body:
                        counters["writes_ok"] += 1
                        window_write_lats.append(dt)
                    else:
                        counters["errors"] += 1
            except Exception:
                with lock:
                    counters["errors"] += 1

            if seq % 10 == 0:
                if args.mixed_workload:
                    mode = (seq // 10) % 3
                    if mode == 0:
                        qsql = f"SELECT temp FROM {dev} LIMIT 20"
                    elif mode == 1:
                        qsql = f"SELECT temp FROM {dev} ORDER BY TIME DESC LIMIT 20"
                    else:
                        qsql = f"SELECT count(temp), avg(temp), min_value(temp), max_value(temp) FROM {dev}"
                else:
                    qsql = f"SELECT temp FROM {dev} LIMIT 20"
                try:
                    status, _, qdt = post_keepalive(conn_box, "/rest/v2/query", {"sql": qsql})
                    with lock:
                        if status == 200:
                            counters["queries_ok"] += 1
                            window_query_lats.append(qdt)
                        else:
                            counters["errors"] += 1
                except Exception:
                    with lock:
                        counters["errors"] += 1
        conn_box[0].close()

    threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(args.threads)]
    for t in threads:
        t.start()

    start_ts = time.time()
    end_ts = start_ts + args.duration_secs

    with open(args.csv, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "elapsed_sec",
            "writes_ok",
            "queries_ok",
            "errors",
            "write_p99_ms",
            "query_p99_ms",
            "tsfiles_total",
            "compactions_total",
            "memtable_bytes",
            "auto_flushes_total",
            "slow_queries_total",
            "timed_out_queries_total",
            "rss_mib",
            "open_fds",
        ])
        while time.time() < end_ts:
            time.sleep(min(args.sample_interval_secs, max(1.0, end_ts - time.time())))
            with lock:
                w_lats = list(window_write_lats)
                q_lats = list(window_query_lats)
                window_write_lats.clear()
                window_query_lats.clear()
                snap = dict(counters)
            m = scrape_metrics(args.host, args.metrics_port)
            rss_mib, fds = sample_linux_proc(args.pid) if args.pid > 0 else (0.0, 0)
            row = [
                round(time.time() - start_ts, 1),
                snap["writes_ok"],
                snap["queries_ok"],
                snap["errors"],
                percentile(w_lats, 99),
                percentile(q_lats, 99),
                m.get("iotdb_rust_tsfiles_total", "0"),
                m.get("iotdb_rust_compactions_total", "0"),
                m.get("iotdb_rust_memtable_bytes", "0"),
                m.get("iotdb_rust_auto_flushes_total", "0"),
                m.get("iotdb_rust_slow_queries_total", "0"),
                m.get("iotdb_rust_timed_out_queries_total", "0"),
                rss_mib,
                fds,
            ]
            writer.writerow(row)
            f.flush()
            print(f"[SOAK {row[0]}s] writes={row[1]} queries={row[2]} err={row[3]} w_p99={row[4]}ms q_p99={row[5]}ms tsfiles={row[6]} rss={row[12]}MiB")

    stop_ev.set()
    for t in threads:
        t.join(timeout=5)
    print(f"Soak completed. Report written to {args.csv}")
    return 0 if counters["errors"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
