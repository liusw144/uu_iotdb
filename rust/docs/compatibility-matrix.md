# Apache IoTDB 2.0.12 Rust 兼容性矩阵

## 1. 文件格式与线协议兼容性

| 层面 | 兼容级别 | 验证状态 |
|------|----------|----------|
| TsFile 2.5.0（v3/v4）非对齐/对齐/表模型 | **逐字节双向兼容** | 全部 Golden 双向校验通过 |
| 编码（PLAIN/RLE/TS_2DIFF/GORILLA/ZIGZAG/CHIMP/SPRINTZ/RLBE/DICTIONARY） | **逐字节双向兼容** | Golden + Proptest 校验通过 |
| 压缩（UNCOMPRESSED/SNAPPY/GZIP/LZ4/ZSTD/LZMA2） | **逐字节双向兼容** | 6 种编解码全通 |
| WAL & Write `PlanNode` 二进制格式 | **逐字节双向兼容** | Golden 校验通过 |
| `.resource` & `.mods`/`.mods2` | **逐字节双向兼容** | Golden 校验通过 |
| Client Thrift RPC（Binary & Compact 协议） | **协议完全兼容** | Java 2.0.12 JDBC & `TableSession` 实测通过 |
| `TsBlock` 列式结果集序列化 | **协议完全兼容** | Java `IoTDBRpcDataSet` 实测通过 |
| `PipeTransferFrame`（HandshakeV2 / Tablet / TsFilePiece / SealV2） | **协议对齐** | 跨语言帧编解码 & 分片重组测试通过 |
| RBAC 密码哈希（MD5 Hex） | **逐字节兼容** | 与 Java `AuthUtils.encryptPassword` 一致 |
| ConfigRegion / SchemaRegion Raft 日志 | **不兼容（状态机语义一致）** | 见 `INCOMPATIBLE.md`（通过 Pipe 或重启快照迁移） |

## 2. 功能与 SQL 兼容矩阵

| 领域 | 支持状态 | 覆盖率 / 说明 |
|------|----------|--------------|
| 表模型 SQL 解析与执行（DDL/DML/查询/JOIN/CTE/窗口/FILL/LastCache） | **完整支持** | 语料解析 **98.30%**；L4 差分 **98.67%（74/75）**；错误码 **20/20** |
| 树模型 SQL 解析与写入（8 个写入 RPC + `INSERT INTO` + Schema 自动创建） | **完整支持** | 语料解析 **98.60%（9,452/9,586）** |
| 树模型查询（通配展开、`SLIMIT/SOFFSET`、`ALIGN BY DEVICE`、`GROUP BY`、事件窗口、`FILL`、`LAST`、`SELECT INTO`） | **完整支持** | 全栈端到端 IT 通过 |
| Schema Template（对齐/非对齐模板、挂载、激活、追加传播） | **完整支持** | 含 `templates.snapshot` 持久化 |
| RBAC 认证与鉴权（用户/角色/树路径权限/表库表权限/系统权限） | **完整支持** | 错误码 801–820 对齐 |
| 生态扩展（UDF/`library-udf`、Trigger、Pipe、Subscription、REST v1/v2/Table v1、MQTT 3.1.1、AINode、LOAD TsFile/CSV） | **完整支持** | 全量单元与端到端网络测试通过 |
| PBTree 磁盘模式 SchemaEngine | **不直接兼容** | `iotdb-tools upgrade-check` 自动检出并提示切换为 Memory 模式 |

## 3. 核心配置项（`iotdb-system.properties`）支持矩阵

| 配置项 | 默认值 | 支持状态 |
|--------|--------|----------|
| `dn_rpc_address` / `dn_rpc_port` | `127.0.0.1` / `6667` | 支持 |
| `dn_data_dirs` / `dn_system_dir` / `dn_wal_dirs` | `data/datanode/...` | 支持 |
| `enable_auto_create_schema` | `true` | 支持 |
| `default_storage_group_level` | `1` | 支持 |
| `boolean_string_infer_type` / `integer_string_infer_type` / `floating_string_infer_type` | `BOOLEAN` / `INT64` / `FLOAT` | 支持 |
| `time_partition_interval` | `604800000`（7 天） | 支持 |
| `timestamp_precision` | `ms` | 支持 |
| `cn_internal_address` / `cn_internal_port` / `cn_consensus_port` | `127.0.0.1` / `10710` / `10720` | 支持 |
| `rest_service_port` / `mqtt_port` / `dn_metric_prometheus_reporter_port` | `18080` / `1883` / `9091` | 支持 |
