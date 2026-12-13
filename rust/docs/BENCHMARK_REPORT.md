# UU-IoTDB Quasi-Production Benchmark & Crash-Recovery Report

- **Date**: 2026-12-14
- **Build**: Rust `release` profile (`opt-level = 3`, `lto = "thin"`, `codegen-units = 1`, `strip = "symbols"`)
- **Features Active**: 2-Phase WAL Group Commit (`WALMode::Sync`), 3-Phase Decoupled Lock-Free MemTable Flush, Cross-Space Compaction + IO Rate Limiter, HTTP/1.1 Keep-Alive REST, Native CLI (`iotdb-tools shell`)
- **Host Environment**:
  - **OS**: Windows 10 Pro (`10.0.19045`) + WSL2 `Ubuntu-24.04` (`Linux 6.18.58.1-microsoft-standard-WSL2`)
  - **CPU**: 12th Gen Intel Core i7-1265U (10C / 12T)
  - **Memory**: 31.7 GiB total (16.6 GiB free)
  - **Binary Sizes**: `iotdb-datanode.exe` = **66.85 MiB**, `iotdb-tools.exe` = **2.52 MiB** (Linux `v0.4.0` `iotdb-datanode` = **59 MiB**)

---

## 1. Resource Footprint & Startup Latency

| Metric | Measured Value | Notes |
| --- | --- | --- |
| **Cold Start Time** | **2,168 ms** | Process launch to `/healthz` HTTP 200 |
| **Idle RSS Memory** | **7.68 MiB** | `WorkingSet64` right after startup |
| **Idle OS Handles** | **107** | Zero background handle bloat |
| **Post-40k-Points RSS** | **19.87 MiB** | After 40,000 points + FLUSH + 400 queries |
| **Post-680k-Points RSS** | **21.12 MiB** | Flat memory curve across 16-thread load (127 handles) |
| **On-Disk Footprint (680k+ pts)** | **15.69 MiB** | 4 sealed TsFiles + WAL + metadata |

---

## 2. Concurrent Write & Query Performance (HTTP/1.1 Keep-Alive REST SQL)

> Note: Each write request executes full single-row SQL parsing, RBAC verification, WAL `Sync` Group Commit, and MemTable insertion over HTTP/1.1 JSON REST (not binary Thrift Tablet batching).

| Workload Profile | Concurrency | Total Data Points | Write Throughput | Write Latency (P50 / P95 / P99) | Query QPS (Post-FLUSH TsFile) | Query Latency (P50 / P95 / P99) | Errors |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **Profile 1 (Standard)** | 8 threads × 500 rows × 10 fields | 40,000 pts | **19,087 pts/s** (1,908.7 req/s) | 4.06 / 4.85 / **5.93 ms** | **1,385.5 QPS** | 5.50 / 9.28 / **11.56 ms** | **0** |
| **Profile 2 (Stress)** | 16 threads × 2,000 rows × 20 fields | 640,000 pts | **41,834 pts/s** (2,091.7 req/s) | 7.54 / 9.45 / **10.76 ms** | **747.8 QPS** | 18.32 / 40.64 / **53.55 ms** | **0** |
| **Profile 3 (1M Points)** | 16 threads × 3,125 rows × 20 fields | **1,000,000 pts** | **44,818 pts/s** (2,240.9 req/s) | 6.48 / 12.85 / **15.70 ms** | **439.9 QPS** | 29.74 / 76.77 / **100.40 ms** | **0** |

> After 1,000,000 points (`Profile 3`), peak RSS memory stayed at **22.57 MiB** (130 OS handles, **22.05 MiB** on-disk footprint), and abrupt force-kill recovery completed in **2,202 ms** with **200/200** unflushed WAL rows intact.

### Table Model (DataFusion SQL) Sanity Latency
- **200-row batch `INSERT` + `GROUP BY device` (`COUNT`, `AVG`)**: **12.30 ms** total (`GROUP BY` query alone: **5.93 ms**).

---

## 3. Abrupt Crash (`SIGKILL` / `TerminateProcess`) WAL Recovery

| Step | Result |
| --- | --- |
| Pre-crash unflushed writes (`root.crash_test.d1`, WAL only, no `FLUSH`) | 200 rows written (`HTTP 200`) |
| Abrupt process termination (`Stop-Process -Force`) | Killed immediately mid-flight |
| Restart & WAL replay latency | **2,465 ms** |
| Post-crash query verification (`SELECT v FROM root.crash_test.d1`) | **200 / 200 rows recovered (0 lost)** |

---

## 4. Interactive CLI & Observability Verification

- **Native CLI (`iotdb-tools shell -e "SELECT s0, s1 FROM root.bench.d0 LIMIT 3"`)**: Verified aligned ASCII grid rendering and non-interactive exit code 0.
- **Prometheus `/metrics`**: Verified all 21 `iotdb_rust_*` metrics (`iotdb_rust_up 1`, `iotdb_rust_tsfiles_total 4`, `iotdb_rust_memtable_bytes 8112`, `iotdb_rust_read_only 0`, `iotdb_rust_memory_rejected_total 0`, `iotdb_rust_slow_queries_total 0`).

---

## 5. Real-World Compatibility Finding & Fix

During initial WSL2 `Ubuntu-24.04` (`glibc 2.39`) testing of the `v0.4.0` release tarball, we discovered:

```text
/lib/x86_64-linux-gnu/libm.so.6: version `GLIBC_2.43' not found
```

- **Root Cause**: GitHub Actions `ubuntu-latest` moved to Ubuntu 26.04 (`glibc 2.43`), making dynamically linked binaries built on `ubuntu-latest` incompatible with Ubuntu 24.04 / 22.04 / Debian 12 / RHEL 9.
- **Fix Applied**: Pinned all Linux release build matrix jobs in `.github/workflows/release.yml` to **`ubuntu-22.04` (`glibc 2.35`)**, ensuring binary compatibility across Ubuntu 22.04+, 24.04+, 26.04+, Debian 12+, and RHEL/Rocky 9+.

---

## 6. Reproducing Locally

```powershell
# Windows 10/11 (PowerShell):
powershell -NoProfile -ExecutionPolicy Bypass -File rust\scripts\bench_windows.ps1 `
  -Threads 16 -RowsPerThread 3125 -Measurements 20
```

```bash
# Linux / Ubuntu / WSL2:
./rust/scripts/bench_ubuntu.sh --threads 16 --rows-per-thread 2000 --measurements 20

# Any platform against a running DataNode:
python3 rust/scripts/bench_load.py --host 127.0.0.1 --rest-port 18080 \
  --threads 16 --rows-per-thread 2000 --measurements 20
```
