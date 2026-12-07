# Changelog

All notable changes to **UU-IoTDB** are documented in this file.

## [0.1.0] - 2026-12-07

### Added
- **Storage & Format (`tsfile`, `iotdb-wal`, `iotdb-plan-serde`, `iotdb-storage`)**: Byte-exact TsFile 2.5.0 (v3/v4) non-aligned/aligned/table read & write, 9 encodings, 6 compressors, WAL crash recovery, `.mods`/`.mods2`, `DataRegion`, background async flusher, and `SystemReadOnly (600)` protection.
- **Table & Tree Models (`iotdb-sql`, `iotdb-schema`, `iotdb-query`, `iotdb-datanode`)**: DataFusion 46 table-model engine (98.30% SQL corpus, 98.67% L4 diff vs Java 2.0.12), Arena-indexed `MTree` + `TagManager` + Schema Templates, tree-model SQL parser (98.60% corpus), all 8 tree write RPCs, `ALIGN BY DEVICE`, `GROUP BY` windows, `FILL`, `SELECT LAST` + `TreeLastCache`, `SELECT INTO`.
- **Clustering (`iotdb-consensus`, `iotdb-confignode`)**: SimpleConsensus, `redb`-backed Raft (100-round chaos verified), `IoTConsensus`, 3-node ConfigNode, BKDR/time partitioning, crash-recoverable `ProcedureExecutor`, streaming `UnionExec` distributed query exchange.
- **Ecosystem & Security (`iotdb-plugin-host`, `iotdb-datanode`, `iotdb-tools`)**: RBAC (`Authorizer` + SQL `CREATE/DROP USER/ROLE`, `GRANT`, `LIST USER/ROLE`), online admin ops SQL (`SET SYSTEM TO READONLY/RUNNING`, `FLUSH` with `Maintain` RBAC + audit), `MemoryManager` (with RPC frame admission & `--memory-budget-mb`), `DiskWatermarkMonitor` (auto read-only with hysteresis & `--disk-min-free-mb`), TCP connection admission (`--max-connections`) & idle-socket eviction (`--idle-timeout-secs`), `AuditLogger`, Prometheus `/metrics` + Kubernetes `/healthz` & `/readyz` probes, crash-safe `fsync` atomic persistence (`atomic_write_synced` / `sync_parent_dir`), `deploy/` templates (`docker-compose.yml`, `prometheus.yml`, `uu-iotdb.service`), REST OpenAPI (v1/v2/Table v1), embedded MQTT 3.1.1, Arrow IPC 1M-row plugin bridge, `library-udf`, Triggers, Pipe cross-language protocol, Subscription Broker, AINode manager, `LOAD TsFile`/CSV, `upgrade-check`, rollback backup, and multi-arch CI/Release (Windows x64, Linux x64, ARM64, RISC-V 64).
