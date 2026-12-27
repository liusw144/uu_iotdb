# UU-IoTDB Architecture

UU-IoTDB is a clean-room Rust port of **Apache IoTDB 2.0.12**, organized into **14 workspace crates** under `rust/crates/`. All 13 handwritten crates strictly enforce `#![deny(unsafe_code)]`.

## 1. Crate Dependency Architecture

```mermaid
flowchart TD
    DN["iotdb-datanode (RPC / REST / MQTT / Metrics / TLS)"]
    CN["iotdb-confignode (Cluster Metadata / Raft / Partitioner)"]
    TOOLS["iotdb-tools (CLI / TsFile Inspect / Snapshot Backup)"]

    QUERY["iotdb-query (Tree Operators + Table DataFusion)"]
    PLUGIN["iotdb-plugin-host (UDF / Trigger / Pipe / Subscription)"]
    SQL["iotdb-sql (Tree & Table SQL Parser)"]
    THRIFT["iotdb-thrift (7 IoTDB Thrift IDLs via pilota)"]
    CONS["iotdb-consensus (Simple / Raft / IoTConsensus TCP)"]
    SCHEMA["iotdb-schema (MTree / Table Catalog)"]
    STOR["iotdb-storage (DataRegion / MemTable / Compaction / TTL)"]
    WAL["iotdb-wal (WAL & Checkpoint Recovery)"]
    PLAN["iotdb-plan-serde (WAL & RPC PlanNode Serde)"]
    COMMON["iotdb-common (Config / StatusCode / Atomic fsync)"]
    TSFILE["tsfile (Apache TsFile 2.5.0 Binary Engine)"]

    DN --> QUERY
    DN --> SQL
    DN --> THRIFT
    DN --> CONS
    DN --> SCHEMA
    DN --> STOR
    DN --> CN
    CN --> CONS
    CN --> THRIFT
    CN --> COMMON
    TOOLS --> STOR
    TOOLS --> WAL
    TOOLS --> TSFILE
    QUERY --> STOR
    QUERY --> SCHEMA
    QUERY --> SQL
    STOR --> WAL
    STOR --> PLAN
    STOR --> TSFILE
    WAL --> PLAN
    PLUGIN --> COMMON
    SCHEMA --> COMMON
    CONS --> COMMON
    PLAN --> COMMON
```

## 2. Write & Recovery Data Path

```mermaid
sequenceDiagram
    participant Client as Client (Thrift / REST / MQTT / JDBC)
    participant Guard as Guard (TLS / RBAC / MemoryManager / DiskWatermark)
    participant DN as DataNode Executor
    participant WAL as WALNode (fsync)
    participant Mem as MemTable (Seq / Unseq)
    participant TsF as TsFileManager + Compaction

    Client->>Guard: Request (TLS 1.2/1.3 or mTLS)
    Guard->>DN: Authorized & within memory/disk watermark
    DN->>WAL: Append PlanNode (CRC32 + atomic write)
    DN->>Mem: Insert into active MemTable
    alt MemTable >= Watermark or FLUSH
        Mem->>TsF: Flush immutable MemTable -> TsFile 2.5.0
        TsF->>TsF: Background Inner-Space Compaction & TTL Purge (skipping pinned TsFiles)
    end
    DN-->>Client: TSStatus(200)
```

## 3. Consensus & Distributed Execution

- **ConfigNode Cluster**: 3+ nodes running real TCP Raft (`TcpRaftTransport`), managing DataNode registration, partition routing (`SeriesPartitionSlot` / `TimePartitionSlot`), greedy load balancing, and crash-recoverable DDL `Procedure` state machines.
- **DataNode Cluster**: Multi-leader `IoTConsensus` over TCP (`TcpIoTTransport`), internal RPC forwarding (`DataNodeInternalRpcServer/Client`), and cross-node distributed query merging (`DistributedTcpExchange`).

## 4. Client Compatibility & Interactive CLI

| Client / Protocol | Transport | Verified In |
| --- | --- | --- |
| Native CLI (`iotdb-tools shell`) | HTTP/1.1 REST (`18080`) | CI `protocol-smoke-test` (Tree + Table) |
| Official `apache-iotdb` Python SDK | Thrift RPC (`6667`) | CI `protocol-smoke-test` (`--require-python-sdk`) |
| Official IoTDB JDBC Driver (`executeBatchStatement`, `fetchMetadata`) | Thrift RPC (`6667`) | `keepalive_batch_metadata_tests` |
| REST API v2 (Tree) & Table v1 (Keep-Alive + Chunked) | HTTP/1.1 / HTTPS (`18080`) | `verify_clients.py` + `tls_mtls_tests` |
| MQTT 3.1.1 / 5.0 | TCP / TLS (`1883`) | `protocol_service_tests` + `tls_mtls_tests` |

Launch the interactive SQL shell (or run batch import/export/schema utilities):

```bash
iotdb-tools shell --host 127.0.0.1 --port 18080 -u root -P root
iotdb-tools import-data --host 127.0.0.1 --port 18080 -u root -P root --in ./data.csv
iotdb-tools export-data --host 127.0.0.1 --port 18080 -u root -P root --sql "SELECT * FROM root.sg.d1" --out ./out.csv
iotdb-tools load-tsfile --host 127.0.0.1 --port 18080 -u root -P root --path ./ext.tsfile --on-success none
iotdb-tools export-schema --host 127.0.0.1 --port 18080 -u root -P root --out ./schema.sql
iotdb-tools import-schema --host 127.0.0.1 --port 18080 -u root -P root --in ./schema.sql
```

## 5. Benchmarks & Verification

Run the end-to-end DataNode Criterion benchmarks locally:

```bash
cargo bench --manifest-path rust/Cargo.toml -p iotdb-datanode
```

Run the TsFile encoding & compression micro-benchmarks:

```bash
cargo bench --manifest-path rust/Cargo.toml -p tsfile
```

Run the full quality gate (`fmt` + `clippy -D warnings` + `rustdoc -D warnings` + all unit, integration, golden Java compatibility, chaos, and `proptest` fuzzing suites):

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File rust\scripts\check.ps1
```
