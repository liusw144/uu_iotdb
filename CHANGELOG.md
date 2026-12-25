# Changelog

All notable changes to **UU-IoTDB** are documented in this file.

## [Unreleased]

### Online Region Migration & DataNode Removal Data-Plane Transfer (M2.2)
- **ConfigNode Control-Plane Region & Node Ops (`iotdb-confignode`, `iotdb-consensus`)**: Added `PartitionManager::{extend_region, remove_region_replica, remove_datanode_record}`, `ConfigControlRequest::{MigrateRegion, ExtendRegion, RemoveRegion, RemoveDataNode}` with Raft-atomic `RegionReplicaSet` commits, and `IoTConsensusNode::{last_search_index, register_peer_at_index}` for pre-snapshot watermark delta replay.
- **Chunked SHA-256 TsFile Snapshot Streaming & Cluster Ops SQL (`iotdb-datanode`)**: Added `region_migrate.rs` (pure-Rust FIPS 180-4 `sha256_hex`, 256 KiB chunked streaming transfer with per-chunk and full-file SHA-256 verification, Tree/Table schema + Catalog device snapshot/restore with Table `data_region_id` remapping, and Windows-safe `TsFileManager::delete_or_defer_files` cleanup) and wired `MIGRATE REGION <id> FROM <from> TO <to>`, `EXTEND REGION <id> TO <to>`, `REMOVE REGION <id> FROM <dn>`, and `REMOVE DATANODE <dn>` across REST and Thrift SQL with `SystemPrivilege::Maintain` RBAC enforcement, two-phase `ExtendRegion -> delta WAL catch-up -> RemoveRegion -> final delta flush` zero-downtime transfer, and unreachable-candidate failover during `REMOVE DATANODE`. Verified end-to-end under 150 live concurrent writes and source DN shutdown in `cluster_region_migration_e2e_tests.rs`.

### Durable Multi-Group `IoTConsensus` DataRegion Replication & Crash Catch-Up (M2.1)
- **Persistent Watermarks, Batched Catch-Up & Multi-Group Multiplexing (`iotdb-consensus`)**: Upgraded `IoTConsensusNode` to persist both `peer_sync_index` (`iot_peer_sync`) and `remote_applied_index` (`iot_remote_applied`) in `iot_wal.redb` for exact restart-safe resume and idempotent deduplication, added `write_local_only` / `ensure_remote_peers` / 256-entry batched `sync_peer` / recursive nested-directory snapshot transfer, upgraded `TcpIoTTransport::register_peer_endpoint` with full multi-address DNS probing (IPv6 + IPv4), and added `GroupScopedIoTTransport` + `MultiGroupTcpIoTServer` (with lazy `IoTGroupResolver` and `spawn_blocking` dispatch) to multiplex all consensus groups over a single TCP port.
- **DataNode Durable `DataRegionConsensusManager` & `--data-consensus-port` (`iotdb-datanode`, `rust/deploy/docker-compose-cluster.yml`)**: Added `--data-consensus-port` (default `10760` in cluster mode), `DataRegionConsensusManager` + `DataRegionIoTStateMachine` persisting WAL logs under `<data_dir>/consensus/{data_region,schema_region}/<id>/iot_wal.redb` with auto-reopen on restart, non-blocking per-peer failure backoff (preventing dead-peer TCP connect stalls), `InternalRpcCommand::ReplicateInRegion` routing from non-replica coordinators to owning replicas, background 250ms catch-up & safe WAL GC loop, and durable `SchemaRegion(0)` DDL replay. Verified end-to-end in `cluster_iot_consensus_durability_tests.rs` (500 Tree rows + 20 Table rows + offline DDL recovered with 0 data loss after restarting the original coordinator and bringing the offline replica back up on fresh ports).

### Table REST `insertTablet`, Client TimeZone & Grafana v2 Endpoints (M1.5)
- **Table REST v1 `POST /rest/table/v1/insertTablet` (`iotdb-datanode`)**: Added row-major Table `insertTablet` endpoint supporting both `column_categories` and legacy `column_catogories`, null bitmaps, `TablePrivilege::Insert` RBAC enforcement + audit logging, and transparent cluster routing via `ClusterRuntime::execute_thrift_insert_tablet`.
- **REST Client `time_zone` Propagation & ISO-8601 Formatting (`iotdb-datanode`, `iotdb-sql`)**: Added `time_zone` body field and `Time-Zone` / `X-Time-Zone` HTTP header parsing with offset/IANA validation, propagation into `ClientSession.zone_id`, `SHOW TIMEZONE` support across Tree and Table SQL, and `time_format: "iso8601"` timestamp formatting.
- **Grafana v2 REST Adapter (`iotdb-datanode`)**: Added `GET /grafana/v2/login` (`/rest/v2/grafana/login`), `GET/POST /rest/v2/grafana/variables` (`/grafana/v2/variable`), `POST /rest/v2/grafana/query` (`/grafana/v2/query/expression`), and `POST /grafana/v2/node`. Verified in `rest_service_tests.rs`.

### Server-Side `PreparedStatement` & Anti-SQL-Injection Binding (M1.4)
- **PreparedStatement SQL Grammar & AST (`iotdb-sql`)**: Added structured `Statement::Prepare`, `Statement::ExecutePrepared`, `Statement::ExecuteImmediate`, `Statement::DeallocatePrepare`, and typed `PreparedLiteral` parsing (`PREPARE <name> FROM <sql>`, `EXECUTE <name> [USING ...]`, `EXECUTE IMMEDIATE '<sql>' [USING ...]`, `DEALLOCATE PREPARE <name>`).
- **AST-Level Safe Parameter Binding, Binary Codec & Thrift RPCs (`iotdb-datanode`)**: Added `prepared.rs` (`prepare_sql_template`, `bind_prepared_sql` replacing `?` `Value::Placeholder` AST nodes with typed/escaped AST literals without raw string interpolation, plus Java `PreparedParameterSerde`-compatible `encode_prepared_parameters`/`decode_prepared_parameters`), session-scoped storage in `SessionManager` with `MAX_PREPARED_STATEMENTS_PER_SESSION = 256` quota and automatic `closeSession` cleanup, and wired `prepareStatement` / `executePreparedStatement` / `deallocatePreparedStatement` across Thrift Binary/Compact, SQL executor (preserving RBAC), and `ClusterRuntime`. Verified in `prepared_statement_tests.rs`.

### Native Thrift `IClientRPCService` Session APIs (M1.3)
- **Native DDL, Delete, Query & Operational RPCs (`iotdb-datanode`)**: Implemented native `IClientRPCService` endpoints over both Binary and Compact wire protocols reusing existing `SchemaRegion`, `StorageEngine`, `TreeLastCache`, `Authorizer`, `QueryManager`, and `ClusterRuntime`: `setStorageGroup`, `deleteStorageGroups`, `createTimeseries`, `createAlignedTimeseries`, `createMultiTimeseries` (with `MultipleError` `sub_status`), `deleteTimeseries`, `deleteData`, `executeRawDataQuery`/`V2`, `executeLastDataQuery`/`V2`, `executeFastLastDataQueryForOnePrefixPath`, `executeFastLastDataQueryForOneDeviceV2`, `executeAggregationQuery`/`V2` (plain + `GROUP BY` interval), `testInsert*` benchmark no-ops, `fetchAllConnectionsInfo`, and `getBackupConfiguration`.
- **Compact Protocol `skip_till_depth` Fix (`iotdb-datanode`)**: Overrode `TInputProtocol::skip_till_depth` on `CompactInputProtocol` using Compact varint/length decoding (fixing `pilota 0.11.10`'s default fixed-width Binary `skip_till_depth` bug on Compact frames). Verified across Binary and Compact in `thrift_session_native_api_tests.rs`.

### Table-Model Full RBAC Enforcement & Privilege SQL (M1.2)
- **Table RBAC SQL AST & Parser (`iotdb-sql`)**: Added structured `TableAuthStatement` AST nodes (`CREATE/DROP/ALTER USER`, `CREATE/DROP ROLE`, `GRANT/REVOKE ROLE`, `GRANT/REVOKE <privs|ALL> [ON ANY | ON DATABASE <db> | ON [TABLE] <db>.<table>] TO/FROM USER|ROLE`, and `LIST USER/ROLE/PRIVILEGES`) aligned with `RelationalSql.g4`.
- **Full Statement-Level Table RBAC & Audit Logging (`iotdb-datanode`)**: Extended `Authorizer` with `revoke_user_table_privilege`, role/user system privilege revocations, DB/table visibility checks (`has_any_table_privilege_in_db`, `has_any_table_privilege_on_table`), and `SystemPrivilege::System` bypass parity with upstream `ITableAuthCheckerImpl`. Wired `execute_statement_with_auth` across Thrift RPC, Table REST (`/rest/table/v1/*`), Thrift Table `insertTablet(write_to_table=true)`, and `ClusterRuntime` (broadcasting mutating RBAC SQL across cluster peers), enforcing `NoPermission (803)` and recording `TABLE_AUTH_DENIED` / `TABLE_RBAC` audit events. Verified in `table_rbac_tests.rs`.

### Cluster Full-Protocol Routing & Query / Compact Protocol Fixes (M1.1)
- **Table Model & Thrift RPC Cluster Routing (`iotdb-datanode`)**: Extended `InternalRpcCommand` (`ForwardTableSql`, `ForwardThriftWrite`), `DataNodeInternalRpcServer` (local-only `spawn_blocking` dispatch preventing forwarding loops), `ClusterRuntime` (`execute_table_sql`, `execute_tree_statement_clustered`, `execute_thrift_write`, plus region-grouped `insertTablets` / `insertRecords` / `insertStringRecords`), `/rest/table/v1/*`, and Thrift Binary/Compact `ClientRpcServer` (`executeStatement*`, `executeBatchStatement`, and all 8 native `insert*` RPCs) for full cluster-wide DDL broadcast with hinted handoff, partitioned DML replication, and healthy-replica query failover. Verified via 3C3D end-to-end test `cluster_table_and_thrift_routing_tests.rs` (including live DN shutdown failover).
- **Spec-Compliant Thrift Compact Input Protocol (`iotdb-datanode`)**: Added `CompactInputProtocol` implementing `TInputProtocol` with proper `field_id_stack` pop in `read_struct_end`, fixing an upstream `pilota 0.11.10` bug that corrupted field-ID deltas after nested structs (e.g., `TsOpenSessionResp` / `TsExecuteStatementResp` fields following `status`) under Thrift Compact wire framing.
- **Table `COUNT(*)` Empty-Projection Fix (`iotdb-query`)**: Updated `IoTDBTableProvider::scan` to build `RecordBatch`es with `RecordBatchOptions::new().with_row_count(Some(chunk.len()))` so DataFusion empty-projection queries such as `SELECT COUNT(*) FROM <table>` succeed cleanly.

## [0.5.3] - 2026-12-23

### Multi-Process 3C3D Clustering & Chaos Resilience
- **Raft Quorum Step-Down & Dynamic DNS Resolution (`iotdb-consensus`)**: Persisted `commit_index` with restart replay in `RaftNode`, added parallel `std::thread::scope` peer replication and `step_down_if_no_quorum` to prevent isolated minority leaders from presenting stale leadership during network partitions, and added `TcpRaftTransport::register_peer_endpoint` for lazy/dynamic container DNS re-resolution after restarts or `docker network disconnect/connect`.
- **ConfigNode Control-Plane RPC & Auto-Election (`iotdb-confignode`)**: Added `--control-port` (default `10710`), `--advertise-host`, `ConfigControlServer`/`ConfigControlClient` (`RegisterDataNode`, `Heartbeat`, `GetOrCreateDataPartition`, `GetClusterOverview`, `GetStatus` with automatic Leader redirection), and decoupled background Raft heartbeat/staggered-election and node-liveness watchdog tasks.
- **DataNode Cluster Runtime, Routing & Hinted Handoff (`iotdb-datanode`, `rust/deploy/docker-compose-cluster.yml`)**: Wired `--seed-config-node`, `--node-id`, `--advertise-host`, and `--data-replication-factor` into `ClusterRuntime` for automatic DataNode registration/heartbeats, partition-routed writes (`nonQuery` + `insertTablet`), replica catch-up via bounded `pending_hints`, single-region failover & multi-shard distributed query exchange, live cluster-wide `SHOW CLUSTER` / `SHOW DATANODES` / `SHOW REGIONS`, and Prometheus cluster topology gauges. Verified end-to-end across a 6-container (`3C3D`, ~32.6 MiB combined RSS) Docker Compose cluster under `docker kill` and `docker network disconnect` fault injection.

### Security, Crash-Consistency & Fault Tolerance
- **Unified RBAC Authentication Across Thrift & Table REST (`iotdb-datanode`)**: Wired `SessionManager` directly to the persistent `Authorizer` (`SessionManager::with_authorizer`) and removed the redundant hardcoded `root/root` check from `/rest/table/v1/*`, ensuring custom users (`CREATE USER`) and rotated `root` passwords (`ALTER USER`) work consistently across Thrift RPC, `SessionManager::open_session`, and REST.
- **Startup Corruption Recovery & Quarantine (`iotdb-storage`, `iotdb-wal`)**: `DataRegion::open` now automatically rebuilds corrupted `.tsfile.resource` files when the underlying `.tsfile` is intact, and quarantines irreparably corrupted `.tsfile` / `.wal` files (`*.corrupted`) so the DataNode boots cleanly and continues serving all remaining healthy files.
- **Mixed-Workload Soak Harness & 72h Cloud Certification (`rust/scripts/soak_monitor.py`, `rust/docs/BENCHMARK_REPORT.md`)**: Added `--mixed-workload` / `--devices` mode driving multi-device `/rest/v2/insertTablet` batch writes alongside rotating `ASC LIMIT`, `ORDER BY TIME DESC LIMIT`, and `COUNT/AVG/MIN/MAX` queries; passed 72.00-hour cloud soak (~307M points across 32 devices, 8.44M requests, 0 errors, 15.14 MiB avg RSS, 3.14 ms server avg query latency, 135 MB disk).

## [0.5.2] - 2026-12-18

### Query Engine, Storage I/O & Observability
- **Positional On-Demand TsFile Reader (`tsfile`)**: Replaced whole-file `std::fs::read` in `TsFileSequenceReader::open` with positional random-access I/O (`ByteSource::File` via `FileExt::read_exact_at` / `seek_read`), reading only head/tail magic + `TsFileMetadata` on open and fetching index nodes and target chunks on demand.
- **Cross-Partition `LIMIT` TsFile Pruning (`iotdb-storage`)**: `SeriesScan::scan_series_with_limit` now scans in-memory MemTables first, orders candidate TsFiles by device start time, and skips opening any TsFile whose `dev_start` is strictly after the `limit`-th earliest distinct timestamp (`EarliestTimestamps`), eliminating multi-partition query latency drift (~8× faster `LIMIT 20` across 8 partitions / 800K points in release benchmarks).
- **`ORDER BY TIME DESC LIMIT` Reverse Early-Stop Pushdown (`tsfile`, `iotdb-storage`, `iotdb-query`)**: Added `TsFileSequenceReader::query_series_desc` (tail-to-head chunk/page/point scan with pagination early-stop), `DescPriorityMergeReader`, `LatestTimestamps` cross-partition pruning, `SeriesScan::scan_series_rev_with_limit`, and reverse pushdown across Tree `ALIGN BY TIME`, `ALIGN BY DEVICE`, and cold-miss `SELECT LAST` (~1.7 ms debug on 600K points).
- **Zero-Decompression `ChunkMetadata::Statistics` Aggregation Pushdown (`tsfile`, `iotdb-storage`, `iotdb-query`)**: Added `SeriesScan::aggregate_series` (`COUNT`, `SUM`, `AVG`, `MIN_VALUE`, `MAX_VALUE`, `FIRST_VALUE`, `LAST_VALUE`) folding clean non-overlapping chunks directly from `ChunkMetadata::Statistics` with zero page decompression while seamlessly falling back to point-level priority merge only on dirty intervals (overlapping unseq/MemTable/`.mods2` or partial boundary filters).
- **Off-Lock MVCC `RegionSeriesSnapshot` Reads (`iotdb-storage`, `iotdb-query`)**: Added `DataRegion::snapshot_series` and RAII `PinnedFilesGuard` so both Tree and Table (`IoTDBTableProvider`) queries capture MemTable slices and pin candidate TsFiles in microseconds, dropping the `DataRegion` mutex immediately before executing disk I/O and decompression.
- **TsFile $O(\log D + \log M)$ B-Tree Index Descent & `TsFileReaderCache` (`tsfile`, `iotdb-storage`)**: Upgraded `find_device_measurement_node_range` and single-measurement metadata lookup (`read_single_measurement_from_root`, `read_aligned_single_measurement_from_root`) to binary-search the TsFile B-Tree index instead of scanning all devices/columns, paired with a bounded LRU `TsFileReaderCache` automatically invalidated on Compaction and TTL eviction.
- **Streaming Chunk-Iterative Compaction (`iotdb-storage`)**: Added `StreamingSeriesMerger` and `StreamingAlignedDeviceMerger` so both non-aligned and aligned Compaction merge lazily one chunk at a time (`O(F * chunk)` constant RAM) without materializing full-series `Vec`s.
- **Unified Protocol Metrics, Live MemTable Memory Watermark & Latency Histograms (`iotdb-datanode`, `rust/deploy/grafana/`)**: Added `iotdb_rust_rest_requests_total`, `iotdb_rust_mqtt_messages_total`, REST auth failure audit tracking, live `memtable_bytes` accounting in `iotdb_rust_memory_used_bytes` / `peak_bytes`, and lock-free atomic Prometheus histograms `iotdb_rust_write_duration_seconds` and `iotdb_rust_query_duration_seconds` (with P50/P95/P99 Grafana panels).

## [0.5.1] - 2026-12-15

### Production Governance, Cluster Ops & Long-Soak Hardening
- **Query Timeout & Tree Memory Budget Guard (`iotdb-datanode`)**: Enforced `query_timeout_ms` (`TSStatusCode::QueryTimeout = 720`, cursor expiration in `fetchResultsV2`, `iotdb_rust_timed_out_queries_total` Prometheus metric) and `MemoryManager` response budget checks (`TSStatusCode::QueryExecutionMemoryNotEnough = 719`).
- **Cluster Ops SQL & Online Region Migration (`iotdb-confignode`, `iotdb-datanode`)**: Added `PartitionManager::migrate_region` and `remove_datanode_and_rebalance` (Raft-persisted online replica rebalancing) plus `SHOW CLUSTER`, `SHOW DATANODES`, and `SHOW REGIONS` SQL.
- **Official Java JDBC Live CI Smoke Test (`rust/scripts/JdbcSmokeTest.java`, `.github/workflows/rust-ci.yml`)**: Added live official `org.apache.iotdb.jdbc.IoTDBDriver` (`iotdb-jdbc 2.0.12`) verification covering `CREATE DATABASE`, `INSERT`, `executeBatch()`, `ResultSet`, and `DatabaseMetaData.getCatalogs()`.
- **Production Operations Assets (`rust/deploy/systemd/`, `rust/scripts/soak_monitor.py`)**: Added hardened `systemd` units (`uu-iotdb-datanode.service`, `uu-iotdb-confignode.service`), `logrotate` policy, installer script, and 24h/72h overnight soak CSV sampler (with automatic HTTP/1.1 Keep-Alive rotation reconnect).
- **3-Phase Lock-Free Decoupled Compaction & Bounded Chunk Splitting (`iotdb-storage`, `iotdb-datanode`)**: Refactored Inner-Space and Cross-Space Compaction into `prepare_*_compaction_tasks` (pinning source TsFiles) -> off-lock `PendingCompaction::execute` -> `commit_compaction_result` / `abort_compaction`, and split compacted chunks every `COMPACTION_MAX_POINTS_PER_CHUNK = 65_536` points (both non-aligned and aligned) so large histories never form monolithic chunks.
- **Storage-Level `LIMIT` Pushdown & Early-Stop Scans (`iotdb-storage`, `iotdb-query`)**: Added `PriorityMergeReader::collect_limit`, `SeriesScan::scan_series_with_limit` (forwarding `Pagination::new(0, limit)` to `TsFileSequenceReader::query_series` when no `.mods2`/partial-TTL applies), `DataRegion::query_series_with_limit`, and `LIMIT`/`OFFSET` pushdown in Tree `ALIGN BY TIME` / `ALIGN BY DEVICE` and Table `IoTDBTableProvider` scans — turning `SELECT ... LIMIT 20` on 150K+ point histories into $O(1)$ single-chunk (~3 ms debug) queries with constant memory.
- **Linux cgroup Memory Limit Auto-Detection (`iotdb-datanode`)**: Added `detect_cgroup_memory_limit` / `resolve_effective_memory_budget_bytes` (supporting cgroup v2 `memory.max` and cgroup v1 `memory.limit_in_bytes`); when `--memory-budget-mb` is unset inside a memory-constrained container, `MemoryManager` automatically caps at 75% of the cgroup ceiling (and scales default MemTable flush threshold) to trigger graceful `709` backpressure before kernel OOMKill.

## [0.5.0] - 2026-12-14

### Performance & Concurrency
- **2-Phase WAL Group Commit (`iotdb-wal`)**: Split `WALNode` queue and disk I/O locks with leader/follower coalescing (`group_commit_wait_us`, `group_commit_max_batch`) so concurrent `WALMode::Sync` writers share a single `fsync` without blocking on disk I/O; exposed `fsync_count()`, `group_commit_batches()`, and `group_committed_entries()`.
- **3-Phase Decoupled Lock-Free MemTable Flush (`iotdb-storage`, `iotdb-datanode`)**: Added `DataRegion::immutable_memtables`, `prepare_flush_tasks()`, `PendingFlushTask::execute()`, and `commit_flush_result()`. `StorageEngine::flush_all()` now executes TsFile encoding and disk I/O completely outside the region lock while foreground writes and reads proceed concurrently with zero visibility gaps.
- **Cross-Space Compaction & IO Rate Limiter (`iotdb-storage`, `iotdb-datanode`)**: Added `DataRegion::compact_cross_space` (merging unpinned unsequence TsFiles into overlapping sequence TsFiles) and token-bucket `CompactionRateLimiter` (`set_compaction_throughput_bytes_per_sec`, `compacted_bytes_total`), wired into `StorageEngine::compact_all`.
- **Chunked Streaming Table Scans & OOM Row Guard (`iotdb-query`)**: Upgraded `IoTDBTableProvider::scan` to emit chunked Arrow `RecordBatch`es (`with_batch_size`), honor early-stop `LIMIT` pushdown, and enforce configurable `with_max_scan_rows` OOM protection (`ResourcesExhausted`).
- **Binary Decoder OOM DoS Hardening (`iotdb-plan-serde`, `iotdb-wal`)**: Added remaining-buffer bounds checks and capped pre-allocations (`read_bounded_count`) across WAL, Checkpoint, and PlanNode deserializers (caught by `proptest` fuzzing) to prevent crafted length prefixes from triggering unbounded allocations.

### Ecosystem & Tooling
- **Interactive Native SQL CLI (`iotdb-tools shell`)**: Added interactive REPL and single-shot (`-e`) SQL CLI supporting both Tree and Table dialects, ASCII table grid rendering, execution timing, and meta-commands (`\help`, `\dialect`, `\db`, `\ping`, `\q`) with zero extra crate dependencies.
- **Official Client Protocol Matrix CI (`verify_clients.py`, `.github/workflows/rust-ci.yml`)**: Upgraded CI `protocol-smoke-test` to run live `iotdb-tools shell`, HTTP/1.1 Keep-Alive Tree+Table REST CRUD, and the official `apache-iotdb` Python SDK over Thrift `6667` (`--require-python-sdk`).
- **Linux Release glibc Compatibility Fix (`.github/workflows/release.yml`)**: Pinned Linux release build runners from `ubuntu-latest` (glibc 2.43) to `ubuntu-22.04` (glibc 2.35) so release binaries run cleanly on Ubuntu 22.04 / 24.04 / Debian 12 / RHEL 9+.
- **Quasi-Production Benchmark & Crash-Recovery Report (`rust/docs/BENCHMARK_REPORT.md`)**: Documented 680k-point concurrent write/query throughput (41.8k pts/s, 21.1 MiB RSS, 0 errors) and abrupt force-kill WAL recovery (200/200 rows, 0 lost).

## [0.4.0] - 2026-12-13

### Security & Quality Hardening
- **Zero-CVE TLS Stack (`iotdb-datanode`)**: Replaced `rustls-rustcrypto 0.0.2-alpha` and deprecated `rustls-pemfile` with `rustls` built-in `ring 0.17.14` + `rustls-pki-types` PEM parser, eliminating all 5 Dependabot GHSA vulnerabilities (`rustls-webpki 0.102.8` × 4, `rsa 0.9.10` Marvin Attack) and reducing total locked crates from 463 to 408 while retaining full Windows x64 / Linux x64 / ARM64 / RISC-V 64 cross-compilation support.
- **Workspace Lints & Release Profile (`rust/Cargo.toml`)**: Enforced `[workspace.lints]` (`unsafe_code = "deny"`, `dbg_macro = "deny"`, `todo = "deny"`, `unimplemented = "deny"`) across all 13 handwritten crates and added `[profile.release]` (`opt-level = 3`, `lto = "thin"`, `codegen-units = 1`, `strip = "symbols"`).
- **CI Security & Doc Gates (`rust/deny.toml`, `.github/workflows/rust-ci.yml`, `rust/scripts/check.ps1`)**: Upgraded `cargo-deny` to `check advisories licenses bans sources`, added daily scheduled security audit, enforced `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`, and added a live `protocol-smoke-test` CI job verifying `/healthz`, `/readyz`, `/metrics`, and HTTP/1.1 Keep-Alive REST CRUD.
- **Malformed-Input Fuzzing Resilience (`iotdb-datanode`)**: Added `proptest_resilience_tests` covering Table/Tree SQL parsers, WAL/Checkpoint decoders, PlanNode RPC/WAL deserializers, bit-flipped/truncated TsFiles, and RFC-4180 CSV roundtrip fidelity (zero-panic guarantee).
- **Observability, Benchmarks & Community Docs**: Added Grafana dashboard & Prometheus alerting rules (`rust/deploy/grafana/`), end-to-end Criterion DataNode benchmark (`iotdb-datanode/benches/datanode_bench.rs`), `rust/docs/ARCHITECTURE.md`, `SECURITY.md`, and `CODE_OF_CONDUCT.md`.

### Added
- **Upstream Apache IoTDB Post-2.0.12 Fixes Ported (`iotdb-query`, `iotdb-storage`, `iotdb-plugin-host`, `iotdb-datanode`)**:
  - `b8f49d4`: `TreeLastCache::update_if_complete` prevents partial-region results from poisoning `LAST` cache.
  - `#19534` & `#19395`: `LOAD TsFile` and `PipeSyncReceiver` reject writes in low-disk/read-only mode (`SystemReadOnly 600`) and validate TsFile `TsFile` magic header/trailer integrity.
  - `#19508`: `TsFileManager::pin_file`/`unpin_file` protects historical TsFiles during Pipe extraction from concurrent Compaction.
  - `#19535`: `SubscriptionBroker` uses `fsync` atomic persistence and deduplicates replayed events after leader failover.
  - `#19522` & `#19581`: Added `SHOW CREATE DATABASE`, `SHOW CREATE TIMESERIES`, and `SELECT ... TZ('<zone>')` time zone clause.
  - `#19607` & `#19577`: RFC-4180 CSV parser preserving quotes and embedded commas in `import_tree_from_csv`.
- **REST HTTP/1.1 Keep-Alive & Chunked Encoding (`iotdb-datanode`)**: Upgraded `RestServer` to reuse persistent TCP/TLS connections (`Connection: keep-alive`) and decode `Transfer-Encoding: chunked` request bodies.
- **JDBC / Client Compatibility RPCs (`iotdb-datanode`)**: Implemented `executeBatchStatement` (`Statement.executeBatch()`) and `fetchMetadata` (`SHOW_DATABASES`, `COLUMNS`, `DATA_TYPE`, `METADATA_IN_JSON`) + `rust/scripts/verify_clients.py`.
- **Verified Snapshot Backup & S3/MinIO Sync (`iotdb-tools`)**: Added `snapshot-backup` and `snapshot-restore` with 128-bit FNV-1a manifest integrity verification and optional `--s3-uri` / `--s3-endpoint` sync.
- **No-Docker 3C3D Cluster Launchers**: Added `rust/deploy/start_3c3d.bat`, `stop_3c3d.bat`, and `start_3c3d.sh`.
- **Security Patch Updates**: Updated 32 transitive crate dependencies in `Cargo.lock` to latest patched releases.

## [0.3.0] - 2026-12-13

### Added
- **Pure-Rust TLS 1.2/1.3 & Mutual TLS (mTLS) (`iotdb-datanode`)**:
  - Added `tls` module (`TlsServerConfig`, `build_tls_acceptor`, `build_tls_connector`) built on `rustls` + `rustls-rustcrypto` (zero C / zero assembly / zero OpenSSL, 100% compatible with Windows x64, Linux x64, ARM64, and RISC-V 64).
  - Wired optional TLS/mTLS (`--tls-cert`, `--tls-key`, `--tls-client-ca`) into Thrift RPC (`ClientRpcServer::serve_with_tls`), OpenAPI REST (`RestServer::serve_with_tls`), and MQTT 3.1.1 (`MqttBrokerServer::serve_with_tls`).
- **Distributed Cross-Node Query TCP Exchange (`iotdb-datanode`)**:
  - Added `InternalRpcCommand::ExecuteQueryFragment` and `DistributedTcpExchange::query_shards` to fan out SQL queries across multiple DataNodes over real TCP and time-order merge returned `TsBlock` frames.
- **Cloud-Native & Open-Source Release Suite**:
  - Added Kubernetes Helm Chart (`rust/deploy/helm/uu-iotdb/`) with StatefulSet, PVC, `/healthz` & `/readyz` probes, Prometheus annotations, and optional TLS/mTLS secret mounting.
  - Added English `README.md` + Chinese `README_CN.md` bilingual documentation.
  - Upgraded `release.yml` with SLSA build provenance attestations (`actions/attest-build-provenance@v2`) and automated multi-arch Docker image publishing to GHCR (`linux/amd64`, `linux/arm64`).

## [0.2.1] - 2026-12-08

### Added
- **MemTable Backpressure & Soak Stability**:
  - Live MemTable memory watermark tracking (`DataRegion::memtable_bytes`) with automatic backpressure flush (`--memtable-flush-mb`, `StorageEngine::maybe_auto_flush`) and Prometheus gauges (`iotdb_rust_memtable_bytes`, `iotdb_rust_auto_flushes_total`).
  - Multi-threaded soak/stability harness (`examples/soak_test.rs`) and abrupt crash zero-loss WAL/mlog recovery tests.
- **3C3D Multi-Process Cluster Orchestration**:
  - `iotdb-confignode` upgraded to real TCP Raft (`TcpRaftTransport`) with `--peers id=host:port,...`.
  - `iotdb-datanode` wired with `--internal-port` (`DataNodeInternalRpcServer`) and `--seed-config-node`, plus `rust/deploy/docker-compose-cluster.yml` for 3C3D deployment.
- **Release & UX Polish**:
  - Clean `<os>-<arch>` multi-arch archive naming (`windows-x86_64.zip`, `linux-x86_64.tar.gz`, `linux-arm64.tar.gz`, `linux-riscv64.tar.gz`) with both `SHA256SUMS.txt` and `SHA512SUMS.txt`.
  - Disabled raw ANSI color codes on Windows legacy CMD and removed duplicate metrics startup log.
  - Added `.github/dependabot.yml`, `CODE_OF_CONDUCT.md`, Feature Request template, and README badges.

## [0.2.0] - 2026-12-07

### Added
- **Real TCP Distributed Consensus & Internal RPC (`iotdb-consensus`, `iotdb-datanode`)**:
  - `TcpRaftTransport` + hardened `TcpRaftServer` (64 MiB frame guard, 10s I/O timeout, `TCP_NODELAY`) with 3-node real TCP failover & `InstallSnapshot` catch-up E2E verification.
  - `TcpIoTTransport` + `TcpIoTServer` for real TCP multi-leader `IoTConsensus` WAL & snapshot replication.
  - `DataNodeInternalRpcServer` + `DataNodeInternalRpcClient` for real TCP cross-node SQL write forwarding (`ForwardSqlWrite`) and remote partition/schema cache invalidation.
- **Storage Maintenance & Log Rotation (`iotdb-storage`, `iotdb-datanode`)**:
  - MemTable memory watermark auto-flush backpressure (`--memtable-flush-mb`, `DataRegion::memtable_bytes`, `StorageEngine::maybe_auto_flush`, `iotdb_rust_memtable_bytes`, `iotdb_rust_auto_flushes_total`).
  - Background inner-space Compaction (`DataRegion::compact_inner_space`) & TTL expired TsFile purge (`StorageEngine::spawn_background_maintenance`, `--compaction-interval-secs`).
  - Multi-threaded soak test harness (`examples/soak_test.rs`) & abrupt crash WAL/mlog zero-loss recovery tests.
  - Automatic size-based rotation for `audit.log` (64 MiB default, 5 retained backups).
- **Server-Side Query Pagination & Governance (`iotdb-datanode`)**:
  - `QueryManager` + real Thrift `fetchResultsV2` / `closeOperation` cursor pagination (`fetch_size` row slicing).
  - `SHOW QUERIES`, RBAC-enforced `KILL QUERY <id>`, slow query detection (`--slow-query-ms`), and new Prometheus metrics (`iotdb_rust_tsfiles_total`, `iotdb_rust_compactions_total`, `iotdb_rust_ttl_purged_files_total`, `iotdb_rust_audit_rotations_total`, `iotdb_rust_active_queries`, `iotdb_rust_slow_queries_total`).
- **Automated Multi-Arch GitHub Releases**:
  - `.github/workflows/release.yml` automatically attaches Windows x64 (`.zip`), Linux x64, ARM64, and RISC-V 64 (`.tar.gz`) binaries + `SHA256SUMS.txt` directly to every `v*` GitHub Release tag.

## [0.1.0] - 2026-12-07

### Added
- **Storage & Format (`tsfile`, `iotdb-wal`, `iotdb-plan-serde`, `iotdb-storage`)**: Byte-exact TsFile 2.5.0 (v3/v4) non-aligned/aligned/table read & write, 9 encodings, 6 compressors, WAL crash recovery, `.mods`/`.mods2`, `DataRegion`, background async flusher, background inner-space Compaction + TTL expiration purge scheduler (`--compaction-interval-secs`), and `SystemReadOnly (600)` protection.
- **Table & Tree Models (`iotdb-sql`, `iotdb-schema`, `iotdb-query`, `iotdb-datanode`)**: DataFusion 46 table-model engine (98.30% SQL corpus, 98.67% L4 diff vs Java 2.0.12), Arena-indexed `MTree` + `TagManager` + Schema Templates, tree-model SQL parser (98.60% corpus), all 8 tree write RPCs, `ALIGN BY DEVICE`, `GROUP BY` windows, `FILL`, `SELECT LAST` + `TreeLastCache`, `SELECT INTO`.
- **Clustering (`iotdb-consensus`, `iotdb-confignode`)**: SimpleConsensus, `redb`-backed Raft (100-round chaos verified + real TCP `TcpRaftTransport`/`TcpRaftServer` 3-node failover & snapshot catch-up), `IoTConsensus`, 3-node ConfigNode, BKDR/time partitioning, crash-recoverable `ProcedureExecutor`, streaming `UnionExec` distributed query exchange.
- **Ecosystem & Security (`iotdb-plugin-host`, `iotdb-datanode`, `iotdb-tools`)**: RBAC (`Authorizer` + SQL `CREATE/DROP USER/ROLE`, `GRANT`, `LIST USER/ROLE`), online admin ops SQL (`SET SYSTEM TO READONLY/RUNNING`, `FLUSH`, `SHOW QUERIES`, `KILL QUERY` with `Maintain` RBAC + audit), server-side Thrift cursor pagination (`fetchResultsV2` + `closeOperation`) & slow query governance (`--slow-query-ms`), `MemoryManager` (with RPC frame admission & `--memory-budget-mb`), `DiskWatermarkMonitor` (auto read-only with hysteresis & `--disk-min-free-mb`), TCP connection admission (`--max-connections`) & idle-socket eviction (`--idle-timeout-secs`), `AuditLogger` (with automatic size-based log rotation & backup retention), Prometheus `/metrics` + Kubernetes `/healthz` & `/readyz` probes, crash-safe `fsync` atomic persistence (`atomic_write_synced` / `sync_parent_dir`), `deploy/` templates (`docker-compose.yml`, `prometheus.yml`, `alerts.yml`, `grafana-dashboard.json`, `uu-iotdb.service`), release E2E benchmark (`bench_e2e`: 12.86M pts/s TsFile write, 8.73M pts/s read), REST OpenAPI (v1/v2/Table v1), embedded MQTT 3.1.1, Arrow IPC 1M-row plugin bridge, `library-udf`, Triggers, Pipe cross-language protocol, Subscription Broker, AINode manager, `LOAD TsFile`/CSV, `upgrade-check`, rollback backup, and multi-arch CI/Release (Windows x64, Linux x64, ARM64, RISC-V 64).
