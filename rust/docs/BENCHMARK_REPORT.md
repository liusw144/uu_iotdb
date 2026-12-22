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

## 5. Six-Category Production Verification Suite (`v0.5.0`)

All 6 production-grade verification categories were executed end-to-end with **0 errors**:

| # | Category | Measured Result |
| --- | --- | --- |
| **1** | **Binary Thrift `insertTablet` Batch Throughput** (`8 threads × 15 tablets × 1,000 rows × 10 cols = 1,200,000 pts`, Release) | **1,189,967 pts/s** (1.008 s total), full 1.2M-point `flush_all()` in **515.1 ms** into 2 sealed TsFiles (**26.5×** faster than single-row HTTP JSON SQL) |
| **2** | **Sustained Mixed Soak + Compaction + TTL** (`20 s`, 4 seq/unseq writers + 2 readers + background Flush/Compaction + TTL purge) | **22,210 writes + 7,500 queries**, **80 live Inner+Cross-Space Compactions**, **1 expired TsFile reclaimed by TTL**, **0 errors** |
| **3** | **Bidirectional Java IoTDB 2.0.12 ↔ UU-IoTDB TsFile Interop** | Java 2.0.12 Golden TsFile loaded (`1 device, 8 pts`); Rust-generated TsFile v4 (`637 B`) passed `TsFileSequenceReader` spec check & cross-node `LOAD` (`25 rows / 75 pts`, 100% match) |
| **4** | **High-Cardinality 10,000 Devices + OOM & Read-Only Guards** | **10,000 distinct devices** ingested in `10.39 s`; **cold restart MTree recovery in `87.2 ms`**; `MemoryManager` OOM guard & `SET SYSTEM TO READONLY (600)` → `RUNNING` verified |
| **5** | **Real 6-Process 3C3D Cluster Fault Injection + TLS 1.3 / mTLS** | 3 TCP-Raft `iotdb-confignode` + 3 `iotdb-datanode` launched; force-killed CN1 & DN3 mid-flight → surviving cluster remained writable (`code=200`), restarted DN3 recovered WAL (`0 lost`); TLS 1.3 & mTLS unauthorized-client rejection passed (`3/3`) |
| **6** | **WSL2 `Ubuntu-24.04` (`glibc 2.39`) Native ext4 1M-Point Test (`v0.5.0` `ubuntu-22.04` binary)** | Cold start **64 ms**, `kill -9` (`SIGKILL`) WAL recovery **68 ms** (`200/200` rows, 0 lost), 1,000,000 pts (**0 errors**), Query P99 **48.13 ms**, Peak RSS **51.6 MiB**, Open FDs **18 → 22**, Disk **22 MiB** |

### Dual-Platform 1,000,000-Point Comparison (Windows 10 vs WSL2 `Ubuntu-24.04` Native ext4)

| Metric (16T × 3,125 rows × 20 fields = 1M pts) | Windows 10 Pro (NTFS) | WSL2 `Ubuntu-24.04` (ext4, `v0.5.0`) |
| --- | --- | --- |
| **Cold Start Time** | 2,740 ms | **64 ms** |
| **`SIGKILL` / Force-Kill WAL Recovery** | 2,202 ms (`200/200`) | **68 ms** (`200/200`) |
| **Single-Row Sync REST Write Throughput** | **44,818 pts/s** (P99 15.70 ms) | 6,842 pts/s (P99 67.64 ms, strict ext4 `fdatasync`) |
| **Post-FLUSH Query P99 Latency (800 queries)** | 100.40 ms (439.9 QPS) | **48.13 ms** (364.1 QPS) |
| **Peak RSS Memory / Open Handles (FDs)** | **22.57 MiB** / 130 handles | 51.6 MiB / **22 FDs** |
| **On-Disk Footprint (1M pts)** | **22.05 MiB** | **22 MiB** |

### Cloud Host Verification (CentOS 7 / Kernel 3.10 / 4 vCPU / 757 MiB Free RAM / 0 Swap)

Executed on a constrained production-like cloud VM (`CentOS 7`, `glibc 2.17`, `757 MiB` available RAM, `0 Swap`) running `v0.5.0` in a local-only Docker container (`127.0.0.1`):

| Verification Item | Measured Result |
| --- | --- |
| **Cold Start / Idle Container Memory** | **674 ms** / **11.44 MiB** |
| **Official Java JDBC Driver (`iotdb-jdbc 2.0.12`, JDK 25)** | **PASS** (`CREATE DATABASE`, `INSERT`, `executeBatch()`, `ResultSet`, `DatabaseMetaData.getCatalogs()`) |
| **40,000-Point Concurrent Benchmark (4T × 1,000 rows × 10 fields)** | **0 errors**, Query P50 **3.50 ms** (189.3 QPS), Post-load Mem **36.15 MiB**, Disk **1.7 MiB** |
| **Real `docker kill -s SIGKILL` WAL Recovery** | **347 ms** restart, **200 / 200** unflushed WAL rows recovered (**0 lost**) |
| **Soak Monitor CSV Sampler (`soak_monitor.py`, 20s)** | 866 writes + 86 queries, **0 errors**, flat P99 (`44.7–48.0 ms` write, `40.0 ms` query) |

---

## 6. 72-Hour Continuous Cloud Soak Tests (`v0.5.0` → `v0.5.2`) & 6-Container 3C3D Chaos Verification

Executed on a constrained cloud VM (**CentOS 7.9, Linux 3.10, Docker `--memory=256m --memory-swap=256m --cpus=1.0`**) running `soak_monitor.py` with 5-minute Prometheus + `/proc` RSS/FD sampling:
- `v0.5.0` / `v0.5.1`: 4 threads driving single-row writes (80% seq + 20% out-of-order) + `ASC LIMIT 20` queries across 4 devices.
- **`v0.5.2` Mixed Workload**: 4 threads driving **batch `/rest/v2/insertTablet` (20 rows × 2 fields = 40 points/batch across 32 devices)** + rotating `ASC LIMIT 20`, `ORDER BY TIME DESC LIMIT 20`, and `COUNT/AVG/MIN/MAX` statistics-pushdown queries.

| Metric | `v0.5.0` Baseline (Pre-Fix) | `v0.5.1` Full 72h Run | **`v0.5.2` Full 72h Mixed-Workload Run** |
| --- | --- | --- | --- |
| **Duration / Outcome** | **16.17 h** → `ExitCode 137 (OOMKilled)` | **72.00 h (`259,200.1s`, 864 samples)** → **PASS** | **72.00 h (`259,200.1s`, 864 samples)** → **PASS (`OOMKilled=false`)** |
| **Total Writes / Data Points** | `1,510,218` rows | `22,159,668` rows | **`7,676,141` batches (~`307,045,640` points across 32 devices)** |
| **Total Queries / Requests** | `149,362` / `1.66M` | `2,215,964` / `24.38M` | **`767,613` mixed queries / `8,443,754` total (`8,443,759` REST)** |
| **Errors** | `1,658` | **`0` (100.000% success)** | **`0` (100.000% success rate)** |
| **Process RSS (`rss_mib`)** | Grew `13.4 → 256 MiB` (OOM) | Avg `11.54 MiB` (`final 8.43`, peak `53.85`) | **Avg `15.14 MiB`** (`min 10.72`, **`max 21.74`**, `final 19.82 MiB`) |
| **Open File Descriptors (`open_fds`)** | `20` | `22–23` constant | **`23 → 145`** (`final 145` for `119` TsFiles; bounded by 128-slot `TsFileReaderCache` LRU, **0 FD leaks**) |
| **Write Latency** | P99 drifted `45 → 435 ms` | P99 avg `47.40 ms` (`final 46.92 ms`) | Server avg **`33.28 ms`** (batch 40 pts); client P99 avg **`199.34 ms`** (`final 197.80 ms`) |
| **Query Latency** | P99 drifted `43 → 540 ms` | P99 avg `53.81 ms` (`final 58.01 ms`) | Server avg **`3.14 ms`** across 307M pts; client P99 avg **`166.86 ms`** (`final 163.90 ms`, flat) |
| **Compactions / TsFiles / Disk** | `1,264` / — / `22 MB` | `4,535` / `12` / `16 MB` | **`2,410` compactions**, `117–119` TsFiles, **`135 MB`** total (~**`0.46 B/point`**) |
| **Slow / Timed-Out / Rejected / RO** | `0 / 0 / 0 / 0` | `0 / 0 / 0 / 0` | **`0 / 0 / 0 / 0`** (`memory_peak = 1.02 MiB / 192 MiB cgroup cap`) |

### Follow-Up `v0.5.2` Optimizations (Eliminating Multi-Partition Query Drift & Adding Production Pushdowns)
- **Positional TsFile I/O + Cross-Partition `LIMIT` Pruning** (`history_growth_query_cost_tests`, release): Across **800,000 points in 8 time partitions**, `LIMIT 20` dropped from `6.98 ms` (whole-file `std::fs::read`) to **`0.87 ms` (~8× faster)** without opening out-of-window partitions.
- **`ORDER BY TIME DESC LIMIT 20` & Zero-Decompression `ChunkMetadata::Statistics` Aggregations** (`six_deep_optimizations_tests`, unoptimized debug): Across **600,000 points (4 partitions, 12 chunks)**, `ORDER BY TIME DESC LIMIT 20 OFFSET 5` ran in **`1.70 ms`** (1 tail chunk scanned), and all 7 aggregations (`COUNT / SUM / AVG / MIN / MAX / FIRST / LAST`) completed in **`1.91 ms` total** (`0.27 ms` each, **`chunks_decoded == 0`**).
- **Off-Lock MVCC `RegionSeriesSnapshot`, $O(\log D + \log M)$ B-Tree Descent + `TsFileReaderCache`, Streaming Compaction, and Native Prometheus Latency Histograms** (`iotdb_rust_write_duration_seconds`, `iotdb_rust_query_duration_seconds`).

### Multi-Container 3C3D Cluster Chaos Verification (WSL2 Docker Compose, 6 Containers × `128 MiB / 0.5 CPU`)
Verified with 3 ConfigNodes (`uu-iotdb-cn1..3`) + 3 DataNodes (`uu-iotdb-dn1..3`, `rf=2`) on a live Docker bridge network:
- **Boot & Auto-Election**: 6/6 nodes `Running`, automatic Raft Leader election (`cn1`) and DataNode registration (`101/102/103`) visible via `SHOW CLUSTER` and `SHOW REGIONS`.
- **Cross-Node Writes & Queries**: Writes via `dn101`/`dn102` (SQL + `insertTablet`) queried from `dn103` returned exact `COUNT / AVG / MAX`.
- **ConfigNode Leader `docker kill` Failover**: Automatic failover `cn1 → cn2` in **`15.74s`**, writes/queries uninterrupted, `cn1` rejoined as `Running` Follower.
- **Network Partition (`docker network disconnect`) on CN Leader & DataNode**: Minority CN stepped down while surviving quorum elected a new leader and accepted new databases/writes; isolated `dn103` was marked `Unknown` while cluster kept writing, and after `docker network connect`, `dn103` caught up via hinted handoff and served consistent `COUNT=40`.
- **DataNode `docker kill` & Recovery**: Killing `dn102` caused **0 data loss** (`COUNT=45` from surviving nodes), recovering cleanly to `6/6 Running` on `docker start`.
- **Total 6-Container Cluster Memory Footprint (`docker stats`)**: **`~32.6 MiB` combined** (`cn1–cn3`: `4.28 / 4.92 / 4.50 MiB`; `dn1–dn3`: `7.18 / 5.42 / 6.34 MiB`).

---

## 7. Real-World Compatibility Finding & Fix

During initial WSL2 `Ubuntu-24.04` (`glibc 2.39`) testing of the `v0.4.0` release tarball, we discovered:

```text
/lib/x86_64-linux-gnu/libm.so.6: version `GLIBC_2.43' not found
```

- **Root Cause**: GitHub Actions `ubuntu-latest` moved to Ubuntu 26.04 (`glibc 2.43`), making dynamically linked binaries built on `ubuntu-latest` incompatible with Ubuntu 24.04 / 22.04 / Debian 12 / RHEL 9.
- **Fix Applied**: Pinned all Linux release build matrix jobs in `.github/workflows/release.yml` to **`ubuntu-22.04` (`glibc 2.35`)** and added **`x86_64-unknown-linux-musl` (`linux-x86_64-musl`, `statically linked`)** verified natively on CentOS 7 (`glibc 2.17`).

---

## 8. Reproducing Locally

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
