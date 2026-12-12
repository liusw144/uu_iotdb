# UU-IoTDB — Independent Rust Implementation Compatible with Apache IoTDB® 2.0.12

**English** | [简体中文](README_CN.md)

[![Rust CI](https://github.com/liusw144/uu_iotdb/actions/workflows/rust-ci.yml/badge.svg)](https://github.com/liusw144/uu_iotdb/actions/workflows/rust-ci.yml)
[![Release](https://img.shields.io/github/v/release/liusw144/uu_iotdb)](https://github.com/liusw144/uu_iotdb/releases)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.85%2B-orange.svg)](https://www.rust-lang.org)
[![Platforms](https://img.shields.io/badge/platforms-Win%20x64%20%7C%20Linux%20x64%20%7C%20ARM64%20%7C%20RISC--V%2064-brightgreen.svg)](https://github.com/liusw144/uu_iotdb/releases)

> **Disclaimer & Trademark Notice**: **UU-IoTDB** is an independent, community-developed open-source Rust time-series database compatible with Apache IoTDB® 2.0.12 and Apache TsFile™ 2.5.0 file formats and wire protocols. It is **not affiliated with, endorsed by, or sponsored by the Apache Software Foundation (ASF)**. `Apache®`, `Apache IoTDB®`, `IoTDB`, and `TsFile` are trademarks or registered trademarks of the Apache Software Foundation.

**UU-IoTDB** is a zero-JRE, pure-Rust time-series database designed for edge gateways, industrial IoT, ARM64/RISC-V 64 hardware, and cloud-native deployments. It achieves byte-exact compatibility with Apache TsFile 2.5.0 (v3/v4) and speaks standard IoTDB 2.0.12 Thrift RPC, OpenAPI REST, and MQTT 3.1.1.

---

## Key Highlights

- **Zero JRE & Instant Startup**: Single native binary (~20 MB), **2.1s cold start** vs. 22.3s on JVM (**10.5x faster**), zero GC stop-the-world pauses.
- **Byte-Exact TsFile 2.5.0 & Dual Models**: Full non-aligned / aligned / Table-Model (`DataFusion 46`) & Tree-Model (`MTree` + `TagManager` + Schema Templates) storage and query engine.
- **Pure-Rust TLS 1.2/1.3 & mTLS**: Zero `ring` / zero OpenSSL C dependencies (`rustls` + `rustls-rustcrypto`), enabling `--tls-cert`, `--tls-key`, and `--tls-client-ca` across Thrift RPC, REST, and MQTT on all 4 architectures including **RISC-V 64**.
- **Production Guards & Observability**: Global `MemoryManager`, MemTable auto-flush backpressure (`--memtable-flush-mb`), disk watermark auto read-only with hysteresis (`--disk-min-free-mb`), background Compaction + TTL expiration purge, rotating `audit.log`, `fetchResultsV2` cursor pagination, `SHOW QUERIES` / `KILL QUERY`, Prometheus `/metrics`, Kubernetes `/healthz` & `/readyz`, Grafana dashboard & alert rules.
- **Distributed Clustering**: Real TCP Raft (`TcpRaftTransport`), real TCP `IoTConsensus` (`TcpIoTTransport`), `DataNodeInternalRpc` SQL write forwarding, and parallel cross-node `DistributedTcpExchange` query merging.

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
- `uu-iotdb-<tag>-linux-arm64.tar.gz`
- `uu-iotdb-<tag>-linux-riscv64.tar.gz`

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
- Kubernetes Helm: `helm install my-iotdb rust/deploy/helm/uu-iotdb`

### 3. Connect with Official Clients (Zero Custom Driver Needed)
- **JDBC (DBeaver / DataGrip / Java)**: `org.apache.iotdb:iotdb-jdbc:2.0.5`, driver `org.apache.iotdb.jdbc.IoTDBDriver`, URL `jdbc:iotdb://127.0.0.1:6667/` (`root`/`root`).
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
