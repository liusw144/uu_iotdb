# UU-IoTDB — Independent Rust Implementation Compatible with Apache IoTDB® 2.0.12

**English** | [简体中文](README_CN.md)

[![Rust CI](https://github.com/liusw144/uu_iotdb/actions/workflows/rust-ci.yml/badge.svg)](https://github.com/liusw144/uu_iotdb/actions/workflows/rust-ci.yml)
[![Release](https://img.shields.io/github/v/release/liusw144/uu_iotdb)](https://github.com/liusw144/uu_iotdb/releases)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.85%2B-orange.svg)](https://www.rust-lang.org)
[![Platforms](https://img.shields.io/badge/platforms-Win%20x64%20%7C%20Linux%20x64%2FARM64%2FRISC--V%2064%20%7C%20macOS%20ARM64-brightgreen.svg)](https://github.com/liusw144/uu_iotdb/releases)

> **Disclaimer & Trademark Notice**: **UU-IoTDB** is an independent, community-developed open-source Rust time-series database compatible with Apache IoTDB® 2.0.12 and Apache TsFile™ 2.5.0 file formats and wire protocols. It is **not affiliated with, endorsed by, or sponsored by the Apache Software Foundation (ASF)**. `Apache®`, `Apache IoTDB®`, `IoTDB`, and `TsFile` are trademarks or registered trademarks of the Apache Software Foundation.

**UU-IoTDB** is a zero-JRE, pure-Rust time-series database designed for edge gateways, industrial IoT, ARM64/RISC-V 64 hardware, and cloud-native deployments. It achieves byte-exact compatibility with Apache TsFile 2.5.0 (v3/v4) and speaks standard IoTDB 2.0.12 Thrift RPC, OpenAPI REST, and MQTT 3.1.1.

---

## Key Highlights

- **Zero JRE & Instant Startup**: Single native binary (~20 MB), **2.1s cold start** vs. 22.3s on JVM (**10.5x faster**), ~15–23 MiB steady RSS (**50x lower**), zero GC stop-the-world pauses.
- **Byte-Exact TsFile 2.5.0, Transparent Encryption & Dual Models**: Full non-aligned / aligned / Table-Model (`DataFusion 46`) & Tree-Model (`MTree` + `TagManager` + Schema Templates + Logical/Table Views) storage and query engine, including `DATE`/`STRING`/`BLOB`/`OBJECT` types, pure-Rust chunk-level `AES-128-CTR` & `SM4-CTR` at-rest encryption, and Hot/Warm/Cold `TieredStoragePolicy`.
- **Advanced 2.0.12 Analytics & Official Python AINode Interop**: Pure-Rust `FFT` / `HighPass` / `LowPass` / `XCorr`, `rate`/`irate`/`increase`/`delta` UDAFs, SQL:2016 Table-Valued Functions (`TUMBLE`, `HOP`, `SESSION`, `CAPACITY`, `M4`, `TREND_MATCH`, `read_tsfile`, `FORECAST`), $O(N+M)$ Table `ASOF JOIN`, operator-level `EXPLAIN ANALYZE`, and live Thrift interop with unmodified official Apache IoTDB 2.0.12 Python 3.11 AINode (`SHOW AINODES`, `CREATE/LOAD MODEL`, `CALL INFERENCE`).
- **Live Streaming & Automation Runtime**: End-to-end `Pipe` historical + realtime replication (`CREATE/START/STOP/DROP/SHOW PIPES`), `Subscription` pub/sub (`CREATE TOPIC`, `pipeSubscribe`), server-side `Trigger` engine (bounded worker pool + timeout isolation), `UDF/UDAF/UDTF` SQL lifecycle, and periodic `Continuous Query (CQ)` scheduler.
- **Enterprise Security & Zero-Downtime Operations**: Full Tree & Table RBAC + `PreparedStatement` anti-SQLi binding, zero-downtime hot-reloading TLS 1.2/1.3 & mTLS (`rustls`), RFC 4511 LDAP v3 Simple Bind (`--ldap-host`), `LOAD '<tsfile>'`, lock-free `SHOW DISK_USAGE`, per-database space quotas, hot `LOAD CONFIGURATION`, and full `iotdb-tools` CLI (`shell`, `import-data`, `export-data`, `load-tsfile`, `export-schema`, `import-schema`, S3 snapshots).
- **Distributed 3C3D Clustering (IPv4 & IPv6)**: Real TCP Raft ConfigNode (`10710` JSON+Thrift mux / `10720` Raft), crash-recoverable DDL `ProcedureExecutor`, durable multi-group `IoTConsensus` (`10760`), online zero-downtime `MIGRATE/EXTEND/REMOVE REGION` & `REMOVE DATANODE`, and two-phase distributed aggregation pushdown.

---

## Performance Benchmarks (`--release`)

Reproduce locally:
```bash
cargo run --release --manifest-path rust/Cargo.toml --example bench_e2e -p iotdb-datanode
```

| Benchmark | Workload | Elapsed | Throughput / Ratio |
|-----------|----------|---------|--------------------|
| **TsFile Aligned Write** | 400,000 pts (100k rows × 4 cols, LZ4 + Gorilla/TS_2DIFF) | `31.10 ms` | **12.86M pts/s** (`0.09 B/pt`) |
| **TsFile Single-Column Read** | 100,000 pts full decode | `11.45 ms` | **8.73M pts/s** |
| **Tree SQL `INSERT`** | 2,000 statements (WAL + RBAC + MTree) | `513.55 ms` | **3,894 stmts/s** |
| **Tree SQL `SELECT`** | 2,000 rows | `1.10 ms` | sub-2ms |
| **Online `FLUSH`** | MemTable → TsFile + `MTree` `fsync` snapshot | `7.46 ms` | atomic crash-safe |

---

## Quick Start

### 1. Pre-built Multi-Architecture Binaries (Recommended)
Download from [GitHub Releases](https://github.com/liusw144/uu_iotdb/releases) (with `SHA256SUMS.txt`, `SHA512SUMS.txt`, and SLSA provenance attestations):
- `uu-iotdb-<tag>-windows-x86_64.zip`
- `uu-iotdb-<tag>-linux-x86_64.tar.gz`
- `uu-iotdb-<tag>-linux-x86_64-musl.tar.gz`
- `uu-iotdb-<tag>-linux-arm64.tar.gz`
- `uu-iotdb-<tag>-linux-riscv64.tar.gz`
- `uu-iotdb-<tag>-macos-arm64.tar.gz`

**Run standalone (Thrift + REST + MQTT + Prometheus):**
```bash
./sbin/iotdb-datanode \
  --host 0.0.0.0 --port 6667 \
  --rest-port 18080 --mqtt-port 1883 --metrics-port 9091 \
  --data-dir ./data
```

**Enable TLS / Mutual TLS (mTLS):**
```bash
./sbin/iotdb-datanode \
  --host 0.0.0.0 --port 6667 --rest-port 18080 --mqtt-port 8883 \
  --tls-cert ./conf/server.crt --tls-key ./conf/server.key \
  --tls-client-ca ./conf/ca.crt
```

### 2. Docker & GHCR
```bash
docker run -d --name uu-iotdb \
  -p 6667:6667 -p 18080:18080 -p 1883:1883 -p 9091:9091 \
  -v uu_iotdb_data:/iotdb/data \
  ghcr.io/liusw144/uu_iotdb:latest
```
Or deploy with Prometheus / 3C3D Cluster Compose / Kubernetes Helm Chart:
- Standalone + Prometheus: `cd rust/deploy && docker compose up -d`
- 3C3D Cluster: `cd rust/deploy && docker compose -f docker-compose-cluster.yml up -d`
- 3C3D Cluster + Official Python AINode: `cd rust/deploy && docker compose -f docker-compose-cluster.yml --profile ainode up -d`
- Kubernetes Helm: `helm install my-iotdb rust/deploy/helm/uu-iotdb`

### 3. AINode Activation & Forecasting Usage

UU-IoTDB supports three AINode operating modes — from zero-dependency standalone forecasting to live 3C3D cluster interop with the unmodified official Apache IoTDB 2.0.12 Python 3.11 AINode:

1. **Mode 1 — Zero-Dependency Built-In Statistical Engine (Enabled by Default)**
   - No Python or external AINode process required. Start `iotdb-datanode` normally and run `SHOW MODELS`, `SELECT forecast(...)`, `CALL INFERENCE(...)`, or Table `FORECAST(...)` immediately (backed by pure-Rust OLS / Holt double-exponential smoothing / Seasonal Naive + `system/ainode_models.json`).
2. **Mode 2 — Standalone DataNode Connected to an External AINode (`--ainode-endpoint`)**
   ```bash
   ./sbin/iotdb-datanode \
     --host 0.0.0.0 --port 6667 --rest-port 18080 --metrics-port 9091 \
     --data-dir ./data \
     --ainode-endpoint 127.0.0.1:10810
   ```
3. **Mode 3 — 3C3D Cluster + Official Python 3.11 AINode (`--profile ainode`)**
   ```bash
   cd rust/deploy
   docker compose -f docker-compose-cluster.yml --profile ainode up -d
   ```
   - The official `apache/iotdb:2.0.12-ainode` container automatically registers with `confignode-1:10710` (JSON + Thrift dual-protocol mux), is continuously monitored by ConfigNode's active `getAIHeartbeat` watchdog, and is auto-discovered by all DataNodes.

**AINode Management & Forecasting SQL Examples:**
```sql
-- 1. Cluster & Model Management (Tree or Table dialect; mutating statements require SYSTEM/MAINTAIN RBAC)
SHOW AINODES;
SHOW CLUSTER;
SHOW AI_DEVICES;
SHOW MODELS;
CREATE MODEL my_model USING URI 'file:///path/to/model';
LOAD MODEL my_model TO DEVICES 'cpu';
SHOW LOADED MODELS;
UNLOAD MODEL my_model FROM DEVICES 'cpu';
DROP MODEL my_model;

-- 2. Tree-Model Forecasting & Inference
SELECT forecast(s1, 'MODEL_ID'='holtwinters', 'OUTPUT_LENGTH'='5', 'PRESERVE_INPUT'='true') FROM root.ai.d1;
CALL INFERENCE(arima, "SELECT s1 FROM root.ai.d1", window=tail(12), generateTime=true, outputLength=5);

-- 3. Table-Model SQL:2016 FORECAST() TVF (supports PARTITION BY & outer DataFusion WHERE/GROUP BY)
SELECT * FROM FORECAST(
  TARGETS => TABLE(sensors PARTITION BY dev ORDER BY time),
  MODEL_ID => 'naive_forecaster',
  OUTPUT_LENGTH => 5,
  OUTPUT_INTERVAL => 1s,
  PRESERVE_INPUT => true
) WHERE is_input = false;
```
Prometheus exports `iotdb_rust_ainodes_running`, `iotdb_rust_ainode_inference_total`, and `iotdb_rust_ainode_inference_duration_seconds` on `/metrics`.

### 4. Connect with Official Clients (Zero Custom Driver Needed)
- **JDBC (DBeaver / DataGrip / Java)**: `org.apache.iotdb:iotdb-jdbc:2.0.12`, driver `org.apache.iotdb.jdbc.IoTDBDriver`, URL `jdbc:iotdb://127.0.0.1:6667/` (`root`/`root`).
- **REST OpenAPI**:
  ```bash
  curl -u root:root -X POST http://127.0.0.1:18080/rest/v2/nonQuery \
    -H "Content-Type: application/json" \
    -d '{"sql":"INSERT INTO root.demo.d1(timestamp, temp) VALUES (1000, 26.5)"}'
  curl -u root:root -X POST http://127.0.0.1:18080/rest/v2/query \
    -H "Content-Type: application/json" \
    -d '{"sql":"SELECT temp FROM root.demo.d1"}'
  ```
- **Python**: `pip install apache-iotdb` | **Go**: `github.com/apache/iotdb-client-go`

---

## Documentation
- Chinese Guide (中文完整安装与使用指南): [README_CN.md](README_CN.md)
- Architecture & Operations: [rust/docs/README.md](rust/docs/README.md)
- Compatibility Matrix: [rust/docs/compatibility-matrix.md](rust/docs/compatibility-matrix.md)
- Migration & Rollback Runbook: [rust/docs/migration-runbook.md](rust/docs/migration-runbook.md)
- Plugin Development Guide: [rust/docs/plugin-dev-guide.md](rust/docs/plugin-dev-guide.md)
- Changelog: [CHANGELOG.md](CHANGELOG.md)

## License & Notice
Licensed under the [Apache License, Version 2.0](LICENSE). Upstream attribution and patent notices are preserved in [NOTICE](NOTICE).
