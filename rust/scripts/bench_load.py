#!/usr/bin/env python3
"""
Production-like concurrent load generator & crash-recovery verifier for UU-IoTDB.
Uses pure Python standard library (zero pip dependencies required) over HTTP/1.1 Keep-Alive.

Measures:
  - Concurrent Tree-model write throughput (rows/s, points/s, P50/P95/P99 latency)
  - Concurrent Table-model write & SQL aggregation query latency (P50/P95/P99)
  - Abrupt SIGKILL crash-recovery phase (--phase pre-crash / --phase post-crash)
"""

import argparse
import base64
import concurrent.futures
import http.client
import json
import math
import statistics
import sys
import time
from typing import List, Tuple


def auth_headers(user: str, password: str) -> dict:
    token = base64.b64encode(f"{user}:{password}".encode()).decode()
    return {
        "Authorization": f"Basic {token}",
        "Content-Type": "application/json",
        "Connection": "keep-alive",
    }


def post_json(
    conn: http.client.HTTPConnection, path: str, payload: dict, headers: dict
) -> Tuple[int, str, float]:
    body = json.dumps(payload)
    t0 = time.perf_counter()
    for attempt in range(2):
        try:
            conn.request("POST", path, body=body, headers=headers)
            resp = conn.getresponse()
            raw = resp.read().decode("utf-8", errors="replace")
            dt_ms = (time.perf_counter() - t0) * 1000.0
            return resp.status, raw, dt_ms
        except (
            http.client.RemoteDisconnected,
            http.client.CannotSendRequest,
            http.client.BadStatusLine,
            ConnectionAbortedError,
            ConnectionResetError,
            BrokenPipeError,
        ):
            conn.close()
            if attempt == 1:
                raise
            conn.connect()
    raise RuntimeError("unreachable")


def percentile(sorted_vals: List[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, math.ceil(len(sorted_vals) * pct / 100.0) - 1))
    return sorted_vals[idx]


def worker_tree_write(
    worker_id: int,
    host: str,
    port: int,
    headers: dict,
    rows_per_worker: int,
    measurements: int,
) -> Tuple[int, int, List[float]]:
    conn = http.client.HTTPConnection(host, port, timeout=30)
    latencies: List[float] = []
    ok_rows = 0
    errors = 0
    dev = f"root.bench.d{worker_id}"
    cols = ", ".join(f"s{m}" for m in range(measurements))
    try:
        for i in range(rows_per_worker):
            ts = (i + 1) * 1000
            vals = ", ".join(f"{20.0 + ((worker_id + i + m) % 100) * 0.1:.2f}" for m in range(measurements))
            sql = f"INSERT INTO {dev}(timestamp, {cols}) VALUES ({ts}, {vals})"
            status, body, dt_ms = post_json(conn, "/rest/v2/nonQuery", {"sql": sql}, headers)
            latencies.append(dt_ms)
            if status == 200 and '"code":200' in body:
                ok_rows += 1
            else:
                errors += 1
    finally:
        conn.close()
    return ok_rows, errors, latencies


def worker_tree_query(
    worker_id: int,
    host: str,
    port: int,
    headers: dict,
    queries_per_worker: int,
    rows_per_worker: int,
) -> Tuple[int, int, List[float]]:
    conn = http.client.HTTPConnection(host, port, timeout=30)
    latencies: List[float] = []
    ok = 0
    errors = 0
    dev = f"root.bench.d{worker_id}"
    mid = max(1000, (rows_per_worker // 2) * 1000)
    try:
        for q in range(queries_per_worker):
            if q % 2 == 0:
                sql = f"SELECT s0, s1 FROM {dev} WHERE time >= {mid} AND time <= {mid + 50000}"
            else:
                sql = f"SELECT COUNT(s0), AVG(s0) FROM {dev}"
            status, body, dt_ms = post_json(conn, "/rest/v2/query", {"sql": sql}, headers)
            latencies.append(dt_ms)
            if status == 200 and "expressions" in body:
                ok += 1
            else:
                errors += 1
    finally:
        conn.close()
    return ok, errors, latencies


def run_benchmark(args: argparse.Namespace) -> int:
    headers = auth_headers(args.user, args.password)

    # Setup database
    conn = http.client.HTTPConnection(args.host, args.rest_port, timeout=30)
    try:
        post_json(conn, "/rest/v2/nonQuery", {"sql": "CREATE DATABASE root.bench"}, headers)
        post_json(
            conn,
            "/rest/table/v1/nonQuery",
            {"sql": "CREATE DATABASE IF NOT EXISTS bench_tbl"},
            headers,
        )
        post_json(
            conn,
            "/rest/table/v1/nonQuery",
            {
                "sql": "CREATE TABLE IF NOT EXISTS bench_tbl.sensors (device STRING TAG, temp DOUBLE FIELD, hum DOUBLE FIELD)",
                "database": "bench_tbl",
            },
            headers,
        )
    finally:
        conn.close()

    # 1. Concurrent Tree writes
    t0 = time.perf_counter()
    total_rows = 0
    total_errors = 0
    write_lats: List[float] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.threads) as ex:
        futs = [
            ex.submit(
                worker_tree_write,
                w,
                args.host,
                args.rest_port,
                headers,
                args.rows_per_thread,
                args.measurements,
            )
            for w in range(args.threads)
        ]
        for f in concurrent.futures.as_completed(futs):
            ok_r, err_r, lats = f.result()
            total_rows += ok_r
            total_errors += err_r
            write_lats.extend(lats)
    write_sec = time.perf_counter() - t0
    write_lats.sort()
    total_points = total_rows * args.measurements

    # 2. Flush to TsFiles so queries exercise both MemTable & TsFile paths
    conn = http.client.HTTPConnection(args.host, args.rest_port, timeout=60)
    try:
        post_json(conn, "/rest/v2/nonQuery", {"sql": "FLUSH"}, headers)
    finally:
        conn.close()

    # 3. Concurrent Tree queries (range + aggregation)
    t1 = time.perf_counter()
    q_ok = 0
    q_err = 0
    query_lats: List[float] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.threads) as ex:
        futs = [
            ex.submit(
                worker_tree_query,
                w,
                args.host,
                args.rest_port,
                headers,
                args.queries_per_thread,
                args.rows_per_thread,
            )
            for w in range(args.threads)
        ]
        for f in concurrent.futures.as_completed(futs):
            ok_q, err_q, lats = f.result()
            q_ok += ok_q
            q_err += err_q
            query_lats.extend(lats)
    query_sec = time.perf_counter() - t1
    query_lats.sort()

    # 4. Table model batch write + GROUP BY aggregation sanity check
    conn = http.client.HTTPConnection(args.host, args.rest_port, timeout=30)
    try:
        t_tbl0 = time.perf_counter()
        values_sql = ", ".join(
            f"({(i + 1) * 1000}, 'dev_{i % 4}', {22.0 + (i % 20) * 0.5:.1f}, {50.0 + (i % 10):.1f})"
            for i in range(200)
        )
        st_ins, body_ins, _ = post_json(
            conn,
            "/rest/table/v1/nonQuery",
            {
                "sql": f"INSERT INTO bench_tbl.sensors(time, device, temp, hum) VALUES {values_sql}",
                "database": "bench_tbl",
            },
            headers,
        )
        assert st_ins == 200 and '"code":200' in body_ins, f"Table batch insert failed: {body_ins}"
        st_q, body_q, tbl_q_ms = post_json(
            conn,
            "/rest/table/v1/query",
            {
                "sql": "SELECT device, COUNT(temp) AS cnt, AVG(temp) AS avg_t FROM sensors GROUP BY device",
                "database": "bench_tbl",
            },
            headers,
        )
        assert st_q == 200 and "avg_t" in body_q, f"Table GROUP BY failed: {body_q}"
        tbl_total_ms = (time.perf_counter() - t_tbl0) * 1000.0
    finally:
        conn.close()

    print(
        json.dumps(
            {
                "threads": args.threads,
                "measurements_per_row": args.measurements,
                "write_rows_ok": total_rows,
                "write_errors": total_errors,
                "write_points_total": total_points,
                "write_elapsed_sec": round(write_sec, 3),
                "write_rows_per_sec": round(total_rows / max(write_sec, 1e-6), 1),
                "write_points_per_sec": round(total_points / max(write_sec, 1e-6), 1),
                "write_p50_ms": round(percentile(write_lats, 50), 2),
                "write_p95_ms": round(percentile(write_lats, 95), 2),
                "write_p99_ms": round(percentile(write_lats, 99), 2),
                "query_ok": q_ok,
                "query_errors": q_err,
                "query_elapsed_sec": round(query_sec, 3),
                "query_qps": round(q_ok / max(query_sec, 1e-6), 1),
                "query_p50_ms": round(percentile(query_lats, 50), 2),
                "query_p95_ms": round(percentile(query_lats, 95), 2),
                "query_p99_ms": round(percentile(query_lats, 99), 2),
                "table_200row_batch_and_groupby_ms": round(tbl_total_ms, 2),
                "table_groupby_ms": round(tbl_q_ms, 2),
            },
            indent=2,
        )
    )
    return 0 if (total_errors == 0 and q_err == 0) else 1


def run_pre_crash(args: argparse.Namespace) -> int:
    headers = auth_headers(args.user, args.password)
    conn = http.client.HTTPConnection(args.host, args.rest_port, timeout=30)
    try:
        post_json(conn, "/rest/v2/nonQuery", {"sql": "CREATE DATABASE root.crash_test"}, headers)
        # Intentionally do NOT call FLUSH: verify WAL durability across SIGKILL.
        for i in range(1, args.crash_rows + 1):
            sql = f"INSERT INTO root.crash_test.d1(timestamp, v) VALUES ({i * 1000}, {i * 1.5:.2f})"
            st, body, _ = post_json(conn, "/rest/v2/nonQuery", {"sql": sql}, headers)
            assert st == 200 and '"code":200' in body, f"pre-crash write failed at {i}: {body}"
    finally:
        conn.close()
    print(f"[PRE-CRASH] Wrote {args.crash_rows} unflushed rows to root.crash_test.d1 (WAL only).")
    return 0


def run_post_crash(args: argparse.Namespace) -> int:
    headers = auth_headers(args.user, args.password)
    conn = http.client.HTTPConnection(args.host, args.rest_port, timeout=30)
    try:
        st, body, _ = post_json(
            conn, "/rest/v2/query", {"sql": "SELECT v FROM root.crash_test.d1"}, headers
        )
        assert st == 200, f"post-crash query failed: HTTP {st} {body}"
        data = json.loads(body)
        got = len(data.get("timestamps", []))
        assert got == args.crash_rows, f"WAL recovery mismatch: expected {args.crash_rows}, got {got}"
        print(f"[POST-CRASH] WAL recovery verified: {got}/{args.crash_rows} rows survived SIGKILL (0 lost).")
    finally:
        conn.close()
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--rest-port", type=int, default=18080)
    ap.add_argument("--user", default="root")
    ap.add_argument("--password", default="root")
    ap.add_argument("--phase", choices=["bench", "pre-crash", "post-crash"], default="bench")
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--rows-per-thread", type=int, default=500)
    ap.add_argument("--measurements", type=int, default=10)
    ap.add_argument("--queries-per-thread", type=int, default=50)
    ap.add_argument("--crash-rows", type=int, default=200)
    args = ap.parse_args()

    if args.phase == "bench":
        return run_benchmark(args)
    if args.phase == "pre-crash":
        return run_pre_crash(args)
    return run_post_crash(args)


if __name__ == "__main__":
    sys.exit(main())
