#!/usr/bin/env python3
"""
Cross-client compatibility verification script for UU-IoTDB.
Verifies:
  1. HTTP/1.1 Keep-Alive persistent REST connection reuse (/ping, /rest/v2/nonQuery, /rest/v2/query)
  2. Official Apache IoTDB Python SDK (`pip install apache-iotdb`) if installed (Thrift 6667)

Usage:
  python rust/scripts/verify_clients.py --host 127.0.0.1 --rpc-port 6667 --rest-port 18080
"""

import argparse
import base64
import http.client
import json
import sys


def verify_rest_keep_alive(host: str, rest_port: int, user: str, password: str) -> None:
    auth = base64.b64encode(f"{user}:{password}".encode()).decode()
    headers = {
        "Authorization": f"Basic {auth}",
        "Content-Type": "application/json",
        "Connection": "keep-alive",
    }
    conn = http.client.HTTPConnection(host, rest_port, timeout=10)
    try:
        # 1. GET /ping
        conn.request("GET", "/ping", headers={"Connection": "keep-alive"})
        r1 = conn.getresponse()
        b1 = r1.read().decode()
        assert r1.status == 200 and "SUCCESS_STATUS" in b1, f"/ping failed: {r1.status} {b1}"

        # 2. Reuse SAME TCP connection for INSERT
        body = json.dumps({"sql": "INSERT INTO root.py_verify.d1(timestamp, temp) VALUES (1000, 28.5)"})
        conn.request("POST", "/rest/v2/nonQuery", body=body, headers=headers)
        r2 = conn.getresponse()
        b2 = r2.read().decode()
        assert r2.status == 200 and '"code":200' in b2, f"INSERT failed: {r2.status} {b2}"

        # 3. Reuse SAME TCP connection for Tree SELECT
        qbody = json.dumps({"sql": "SELECT temp FROM root.py_verify.d1"})
        conn.request("POST", "/rest/v2/query", body=qbody, headers=headers)
        r3 = conn.getresponse()
        b3 = r3.read().decode()
        assert r3.status == 200 and "28.5" in b3, f"SELECT failed: {r3.status} {b3}"

        # 4. Reuse SAME TCP connection for Table Model CREATE + INSERT + SELECT
        for tsql in [
            "CREATE DATABASE IF NOT EXISTS py_tbl",
            "CREATE TABLE IF NOT EXISTS py_tbl.metrics (device STRING TAG, temp DOUBLE FIELD)",
            "INSERT INTO py_tbl.metrics(time, device, temp) VALUES (1000, 'd1', 42.5)",
        ]:
            conn.request(
                "POST",
                "/rest/table/v1/nonQuery",
                body=json.dumps({"sql": tsql, "database": "py_tbl"}),
                headers=headers,
            )
            rt = conn.getresponse()
            bt = rt.read().decode()
            assert rt.status == 200 and '"code":200' in bt, f"Table nonQuery failed: {rt.status} {bt}"

        conn.request(
            "POST",
            "/rest/table/v1/query",
            body=json.dumps({"sql": "SELECT device, temp FROM metrics", "database": "py_tbl"}),
            headers=headers,
        )
        rq = conn.getresponse()
        bq = rq.read().decode()
        assert rq.status == 200 and "42.5" in bq, f"Table query failed: {rq.status} {bq}"
        print("[OK] REST HTTP/1.1 Keep-Alive (Tree + Table CRUD on 1 reused TCP connection) passed.")
    finally:
        conn.close()


def verify_official_python_sdk(
    host: str, rpc_port: int, user: str, password: str, required: bool = False
) -> None:
    try:
        from iotdb.Session import Session  # type: ignore
    except ImportError as exc:
        if required:
            raise RuntimeError(
                "`apache-iotdb` Python SDK is required (--require-python-sdk) but not installed"
            ) from exc
        print("[SKIP] `apache-iotdb` Python SDK not installed (`pip install apache-iotdb` to test Thrift).")
        return

    session = Session(host, rpc_port, user, password)
    session.open(False)
    try:
        session.execute_non_query_statement("CREATE DATABASE root.py_sdk")
        session.execute_non_query_statement(
            "INSERT INTO root.py_sdk.d1(timestamp, v) VALUES (1000, 99.0)"
        )
        ds = session.execute_query_statement("SELECT v FROM root.py_sdk.d1")
        rows = []
        while ds.has_next():
            rows.append(str(ds.next()))
        ds.close_operation_handle()
        assert len(rows) >= 1, "Expected >= 1 row from Thrift SELECT"
        print(f"[OK] Official `apache-iotdb` Python SDK Thrift RPC passed ({len(rows)} row(s)).")
    finally:
        session.close()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--rpc-port", type=int, default=6667)
    ap.add_argument("--rest-port", type=int, default=18080)
    ap.add_argument("--user", default="root")
    ap.add_argument("--password", default="root")
    ap.add_argument("--require-python-sdk", action="store_true")
    args = ap.parse_args()

    verify_rest_keep_alive(args.host, args.rest_port, args.user, args.password)
    verify_official_python_sdk(
        args.host, args.rpc_port, args.user, args.password, required=args.require_python_sdk
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
