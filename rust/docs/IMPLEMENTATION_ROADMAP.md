# UU-IoTDB (Rust Port of Apache IoTDB 2.0.12) 剩余功能落地执行计划

> **文档用途**：本计划面向后续接手开发的 AI 编码助手与工程师，将 `uu-iotdb`（当前基线 `v0.5.3` / `main`）相对上游 **Apache IoTDB 2.0.12** 尚未移植或尚未接入主链路的功能，拆解为 **6 个里程碑（M1–M6）、24 个原子任务**。每个任务均给出**上游参考源码、Rust 改动文件、设计避坑要点与硬性验收标准**，可直接按序认领、开发、验证并勾选进度。

---

## 0. AI 执行总则与不可违背约束（每次开工必读）

1. **严禁修改上游源码**：禁止修改 `iotdb-core/`、`iotdb-protocol/`、`iotdb-client/` 等上游目录；所有代码改动仅限 `rust/` 目录。
2. **双仓同步规范**：
   - 主开发目录：`e:\iotdb-2.0.12\rust\`
   - 独立开源镜像仓：`e:\iotdb-2.0.12\rust\.work\uu_iotdb\`（remote `origin` = `https://github.com/liusw144/uu_iotdb.git`，分支 `main`）
   - 每次完成并通过门禁后，将改动镜像同步至 `.work\uu_iotdb` 并推送 `main`。
3. **强制质量门禁（零妥协）**：
   - 任何代码提交前必须完整通过 `powershell -NoProfile -ExecutionPolicy Bypass -File rust\scripts\check.ps1`（涵盖 `cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo doc --workspace --no-deps` (`-D warnings`)、`cargo test --workspace`）。
   - 严禁通过删除/跳过现有测试或放宽 lint 掩盖失败。
4. **已验证的工程红线（避坑铁律）**：
   - **Windows 文件句柄与 MVCC 删盘**：Windows 禁止删除已被打开句柄的文件；所有 TsFile 淘汰/清理必须经 `TsFileManager::delete_or_defer_files`（[tsfile_resource.rs](../crates/iotdb-storage/src/tsfile_resource.rs)），禁止绕过 pin 计数直接 `fs::remove_file`。
   - **Tokio 运行时防死锁**：同步函数（如 `execute_tree_statement`、`ClientRpcServer::handle_execute_statement`）禁止在可能处于单线程 `#[tokio::test]` 的路径中调用 `tokio::task::block_in_place`；同步网络调用请使用带显式超时的 `std::net::TcpStream`，异步路径用 `tokio::task::spawn_blocking`。
   - **Raft 心跳退位顺序**：ConfigNode Leader 必须**先** `raft.replicate_all()` 探测多数派，**再**判断 `step_down_if_no_quorum()`（[rpc.rs](../crates/iotdb-confignode/src/rpc.rs)），防止 Windows NTFS `fsync` 停顿导致误退位。
   - **零凭据残留 & 临时环境清理**：禁止将任何密码写入仓库；WSL2/Docker 联调结束后必须清理容器、卷、测试镜像与 `/tmp` 临时目录。
5. **标准推进 SOP（每次会话执行流程）**：
   - `读取本计划认领 1~2 个未勾选任务` → `查阅对应上游 Java/Python 参考源码对齐语义` → `编写 Rust 实现与集成测试` → `跑通 check.ps1` → `涉及多进程/跨协议时在 WSL2 Docker 实机验证并清理` → `勾选本文件 [x] 并更新 CHANGELOG.md / compatibility-matrix.md` → `同步推送至 uu_iotdb`。

---

## 1. 里程碑进度总览

| 里程碑 | 主题 | 优先级 | 核心价值 | 进度 |
|---|---|---|---|---|
| **M1** | 生产核心短板补齐（集群全协议路由、表 RBAC、Session 直调 RPC、`PreparedStatement`） | **P0** | 消除存量 Java/Python 客户端接入与权限/路由盲区 | `5 / 5` ✅ |
| **M2** | 分布式存储与集群高可用深化（DataRegion 持久化共识、在线迁移搬迁、分布式 DDL/聚合、IPv6） | **P0** | 从“提示移交集群”升级为“强持久化生产集群” | `4 / 4` ✅ |
| **M3** | IoTDB 2.0.12 高级 SQL、时序函数、TVF 与运维语法 | **P1** | 对齐 2.0.12 分析能力（FFT/M4/`read_tsfile`/`ASOF JOIN`/速率函数/模板与视图） | `5 / 5` ✅ |
| **M4** | AINode 全链路打通与官方 Python 实机联调 | **P1** | 原生支持时序大模型与统计预测（含零依赖纯 Rust 兜底） | `4 / 4` ✅ |
| **M5** | 数据流与插件生态接入服务端（Pipe / Subscription / Trigger / UDF / CQ） | **P1/P2** | 将 `iotdb-plugin-host` 从库级骨架全面接入生产运行时 | `4 / 4` ✅ |
| **M6** | 企业级安全、存储高级特性与 CLI 工具链对等 | **P2** | 加密、大对象、分层存储、证书热载与批处理工具全齐 | `2 / 2` ✅ |

---

## 2. 详细任务拆解与执行规范

---

### Milestone 1（P0）：生产核心短板补齐

#### - [x] **M1.1 补齐 Table 模型与 Thrift RPC 的集群跨节点路由**
- **背景差距**：当前 [cluster.rs](../crates/iotdb-datanode/src/cluster.rs) 仅路由了 Tree 模型的 REST 接口；Table 模型 `/rest/table/v1/*` 以及全部 Thrift RPC（`rpc.rs`）在集群模式下仍只读写本机。
- **上游参考**：
  - `iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/planner/distribute/`
  - `iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/thrift/impl/ClientRPCServiceImpl.java`
- **Rust 目标文件**：
  - `rust/crates/iotdb-datanode/src/cluster.rs`
  - `rust/crates/iotdb-datanode/src/rest.rs`
  - `rust/crates/iotdb-datanode/src/rpc.rs`
- **实现要点**：
  1. `InternalRpcCommand` 新增 `ForwardTableSql { database: Option<String>, sql: String, username: String, is_query: bool }` 及 `ForwardTableTablet { ... }`，并在 `DataNodeInternalRpcServer` 仅执行本地（防止转发环路）。
  2. `ClusterRuntime` 统一提供 Table 模型的 DDL 广播（`CREATE/ALTER/DROP DATABASE/TABLE`）、按 `(database, table, device_tags, time_slot)` 分区写入复制、以及单 Region 故障切换/多 Region 汇聚查询。
  3. 在 `rpc.rs`（`handle_execute_statement`、`insertTablet/insertRecord/...`）和 `rest.rs`（`handle_table_sql`）检测到 `self.cluster` 非空时路由至 `ClusterRuntime`（注意 `rpc.rs` 同步方法内避免在单线程 runtime 调用 `block_in_place`，可将 `handle_connection` 对应分支改为 `async` 直接 `.await`）。
- **验收标准**：
  - 新增 `rust/crates/iotdb-datanode/tests/cluster_table_and_thrift_routing_tests.rs`：3C3D 模式下通过 Thrift Binary/Compact 客户端与 `/rest/table/v1/*` 在 DN1 建表写入，在 DN3 查出完整结果；杀掉 1 个 DN 后读写不中断。

#### - [x] **M1.2 补齐 Table 模型全量 RBAC 表级鉴权与权限 SQL**
- **背景差距**：`Authorizer` 目前完整拦截 Tree 模型与登录认证，但 Table 模型 `executor.rs` 尚未逐语句执行 `TablePrivilege` 鉴权，且缺少 Table 侧完整 `GRANT/REVOKE` SQL。
- **上游参考**：
  - `iotdb-core/datanode/src/main/java/org/apache/iotdb/db/auth/AuthorityChecker.java`
  - `iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/execution/config/metadata/relational/RelationalAuthorizerExecutionVisitor.java`
- **Rust 目标文件**：
  - `rust/crates/iotdb-datanode/src/auth.rs`
  - `rust/crates/iotdb-datanode/src/executor.rs`
  - `rust/crates/iotdb-sql/src/ast.rs`、`parser.rs`
- **实现要点**：
  1. 在 `executor.rs` 入口接入 `auth: &Authorizer`（兼容保留旧签名或提供 `execute_statement_with_auth` 并让 `rpc.rs`/`rest.rs` 全面调用）。
  2. 强制拦截 Table 模型全部语句权限：`CREATE/DROP/ALTER`（`Create/Drop/Alter`）、`INSERT/UPDATE`（`Insert`）、`DELETE`（`Delete`）、`SELECT/SHOW/DESCRIBE`（`Select`）、系统运维语句（`SystemPrivilege`），审计失败事件至 `AuditLogger`。
  3. 在 Table SQL 方言下打通 `CREATE/DROP/ALTER USER`、`CREATE/DROP ROLE`、`GRANT/REVOKE <priv> ON [DATABASE <db> | TABLE <db>.<table> | ANY] TO/FROM USER/ROLE <name>`、`LIST PRIVILEGES`。
- **验收标准**：
  - 新增 `rust/crates/iotdb-datanode/tests/table_rbac_tests.rs`：普通用户无权建表/查表返回 `NoPermission (803)`；授权特定表 `SELECT` 后仅能查该表不能写/删；撤销权限后立即失效。

#### - [x] **M1.3 补齐 Thrift `IClientRPCService` 高频直调方法（Java/Python/Go `Session` 全面兼容）**
- **背景差距**：`client.thrift` 共 63 个方法，当前 `rpc.rs` 已实现 20 个，存量官方 `Session` 代码调用原生非 SQL DDL/查询接口会失败。
- **上游参考**：
  - `iotdb-protocol/thrift-datanode/src/main/thrift/client.thrift`
  - `iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/thrift/impl/ClientRPCServiceImpl.java`
- **Rust 目标文件**：
  - `rust/crates/iotdb-datanode/src/rpc.rs`
  - `rust/crates/iotdb-datanode/src/tree_write.rs`
- **实现要点**：
  1. 接入原生 DDL & 删除 RPC：`setStorageGroup`、`deleteStorageGroups`、`createTimeseries`、`createAlignedTimeseries`、`createMultiTimeseries`、`deleteTimeseries`、`deleteData`。
  2. 接入原生查询 RPC：`executeRawDataQuery` / `executeRawDataQueryV2`、`executeLastDataQuery` / `executeLastDataQueryV2`、`executeFastLastDataQueryForOnePrefixPath`、`executeFastLastDataQueryForOneDeviceV2`、`executeAggregationQuery` / `executeAggregationQueryV2`。
  3. 接入测试/诊断辅助 RPC：`testInsertTablet` / `testInsertRecord`（空操作快速返回 200）、`fetchAllConnectionsInfo`、`getBackupConfiguration`。
  4. **严格复用**已有 `tree_schema`、`storage`、`tree_executor` 内部逻辑，禁止在 `rpc.rs` 复制执行引擎代码。
- **验收标准**：
  - 新增 `rust/crates/iotdb-datanode/tests/thrift_session_native_api_tests.rs`，同时支持 Binary 与 Compact 协议覆盖上述全部新增 RPC 方法。

#### - [x] **M1.4 实现服务端 `PreparedStatement`（对齐 2.0.12 防 SQL 注入重构）**
- **上游参考**：
  - `iotdb-protocol/thrift-datanode/src/main/thrift/client.thrift`（`prepareStatement` / `executePreparedStatement` / `deallocatePreparedStatement`）
  - `iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/sql/ast/Prepare.java`、`Execute.java`、`Deallocate.java`
- **Rust 目标文件**：
  - `rust/crates/iotdb-datanode/src/session.rs`
  - `rust/crates/iotdb-datanode/src/rpc.rs`
  - `rust/crates/iotdb-datanode/src/executor.rs`
  - `rust/crates/iotdb-sql/src/ast.rs`、`parser.rs`
- **实现要点**：
  1. 在 `ClientSession` 中维护 `prepared_statements: HashMap<String, PreparedStmtEntry>`（随 `closeSession` 自动清理，限制单会话最大数量防内存滥用）。
  2. 支持 SQL `PREPARE <name> FROM <sql>`、`EXECUTE <name> [USING v1, v2, ...]`、`DEALLOCATE PREPARE <name>` 与 Thrift `prepareStatement` / `executePreparedStatement` / `deallocatePreparedStatement`。
  3. 参数绑定必须在 **AST/字面量值层** 安全替换（转义字符串或构造类型化 `Expr::Value`），严禁裸字符串拼接，彻底杜绝 `' OR '1'='1` 注入。
- **验收标准**：
  - 新增 `rust/crates/iotdb-datanode/tests/prepared_statement_tests.rs`：覆盖位置参数 `?` 绑定、恶意注入载荷拒绝破坏语义、Thrift & SQL 双路径及会话关闭释放。

#### - [x] **M1.5 补齐 REST 表模型 `insertTablet`、客户端时区设置（2.0.12）与 Grafana 适配**
- **上游参考**：
  - `external-service-impl/rest/src/main/java/org/apache/iotdb/rest/protocol/v2/impl/RestApiServiceImpl.java`
  - `external-service-impl/rest/src/main/java/org/apache/iotdb/rest/protocol/table/v1/`
- **Rust 目标文件**：
  - `rust/crates/iotdb-datanode/src/rest.rs`
- **实现要点**：
  1. 新增 `POST /rest/table/v1/insertTablet`（接收 `database`、`table`、`column_names`、`column_catogories`/`column_categories`、`data_types`、`timestamps`、`values` 并批量写入 Table 存储，集群模式下透传路由）。
  2. 支持请求体/Header 携带 `time_zone`（如 `+08:00` / `Asia/Shanghai`），透传至 `ClientSession.zone_id` 并在时间格式化查询中生效。
  3. 新增 `GET /rest/v2/grafana/variables` 与 `POST /rest/v2/grafana/query` 基础适配端点。
- **验收标准**：
  - 扩展 `rust/crates/iotdb-datanode/tests/rest_service_tests.rs`，覆盖表模型 `insertTablet` 批量写入、时区参数透传与 Grafana 端点。

---

### Milestone 2（P0）：分布式存储与集群高可用深化

#### - [x] **M2.1 为 DataRegion 接入持久化 `IoTConsensus` 多副本同步与断点追赶**
- **背景差距**：当前多进程 3C3D 的 `pending_hints` 仅存内存，节点重启即丢失；`iotdb-consensus` 已内置 `IoTConsensusNode` + `TcpIoTServer` + `TcpIoTTransport`。
- **上游参考**：
  - `iotdb-core/consensus/src/main/java/org/apache/iotdb/consensus/iot/`
  - `iotdb-core/datanode/src/main/java/org/apache/iotdb/db/consensus/statemachine/dataregion/DataRegionStateMachine.java`
- **Rust 目标文件**：
  - `rust/crates/iotdb-consensus/src/iot.rs`（增加类似 `TcpRaftTransport` 的 `register_peer_endpoint` 动态 DNS 解析）
  - `rust/crates/iotdb-datanode/src/cluster.rs`、`main.rs`
- **实现要点**：
  1. 为 `iotdb-datanode` 新增 `--data-consensus-port`（默认 `10760`），每个 `DataRegion` 实例绑定一个持久化 `IoTConsensusNode`（落盘日志至 `data_dir/consensus/data_region/<id>`）。
  2. 写入请求先提交本地 `IoTConsensusNode::write` 落盘，再由后台异步复制线程同步到 `RegionReplicaSet` 其余副本并按需触发 TsFile 快照追赶；断网或重启后基于持久 `search_index` 自动补齐，彻底替代易失内存 `pending_hints`。
- **验收标准**：
  - 新增 `rust/crates/iotdb-datanode/tests/cluster_iot_consensus_durability_tests.rs`：模拟 DN3 停机期间写入 500 条、**重启 DN1（原协调者）后再拉起 DN3**，验证 DN3 仍能从持久化共识日志恢复全部 500 条数据（0 丢失）。

#### - [x] **M2.2 打通在线 Region 迁移与节点摘除的真实数据面搬迁**
- **上游参考**：
  - `iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/procedure/impl/region/RegionMigrateProcedure.java`
  - `iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/snapshot/SnapshotTaker.java`
- **Rust 目标文件**：
  - `rust/crates/iotdb-confignode/src/rpc.rs`、`partition.rs`
  - `rust/crates/iotdb-datanode/src/cluster.rs`、`tree_executor.rs`
- **实现要点**：
  1. 接入 SQL：`MIGRATE REGION <region_id> FROM <from_dn> TO <to_dn>`、`EXTEND REGION <region_id> TO <to_dn>`、`REMOVE REGION <region_id> FROM <dn_id>`、`REMOVE DATANODE <dn_id>`。
  2. 数据面执行流程：源节点调用 `SnapshotTaker::take_snapshot` 打包 TsFile 快照 → 通过 `DataNodeInternalRpcClient` 分块流式传输至目标节点（校验 SHA-256）→ 目标节点 `SnapshotLoader::load_snapshot` 挂载并加入副本集 → ConfigNode Raft 原子提交新 `RegionReplicaSet` → 源节点安全延迟删除旧副本。
- **验收标准**：
  - 新增 `rust/crates/iotdb-datanode/tests/cluster_region_migration_e2e_tests.rs`：在真实 3 DataNode 间执行 `MIGRATE REGION`，迁移期间持续写入不断流，迁移后关闭源 DN 仍可从目标 DN 查出 100% 历史+增量数据。

#### - [x] **M2.3 接入 `ProcedureExecutor` 分布式 DDL 与两阶段分布式聚合下推**
- **Rust 目标文件**：
  - `rust/crates/iotdb-confignode/src/rpc.rs`、`main.rs`
  - `rust/crates/iotdb-datanode/src/cluster.rs`
- **实现要点**：
  1. 将 `ProcedureExecutor` 接入 `ConfigControlServer`，处理 `CREATE/DROP DATABASE`、`CREATE/DROP TABLE` 分布式两阶段过程（记录持久化 `cn_proc.redb`，支持 Leader 切换后自动恢复未完成 Procedure）。
  2. 升级 `DistributedTcpExchange` 支持两阶段聚合下推：识别 `COUNT / SUM / AVG / MIN_VALUE / MAX_VALUE / FIRST_VALUE / LAST_VALUE` 多 Region 查询时，各分片仅返回局部聚合结果（如 `AVG` 返回 `(sum, count)`），协调节点做全局归并，避免拉取全量原始点。
- **验收标准**：
  - 扩展 `distributed_tcp_exchange_tests.rs` 验证跨 3 分片 `COUNT / SUM / AVG / MIN / MAX` 两阶段结果精确一致，且网络传输字节数显著小于全量拉取。

#### - [x] **M2.4 IPv6 集群地址解析与双栈监听适配（2.0.12 新增）**
- **Rust 目标文件**：
  - `rust/crates/iotdb-confignode/src/main.rs`、`rpc.rs`
  - `rust/crates/iotdb-datanode/src/main.rs`、`cluster.rs`
  - `rust/crates/iotdb-consensus/src/raft.rs`
- **实现要点**：
  1. 抽取统一的 `format_host_port(host: &str, port: u16) -> String` 与 `parse_host_port(addr: &str) -> Result<(String, u16)>` 到 `iotdb-common`，正确处理 `[::1]:10720`、`[::]:6667` 与 IPv4/DNS 主机名。
  2. 替换全部手写 `format!("{host}:{port}")` 和 `rsplit_once(':')`。
- **验收标准**：
  - 在 `iotdb-common` 与 `iotdb-confignode` 增加 IPv6 loopback (`[::1]`) 绑定与 Raft/RPC 互通单元测试。

---

### Milestone 3（P1）：IoTDB 2.0.12 高级 SQL、内置函数与 TVF

#### - [x] **M3.1 表模型速率/增量聚合函数与 2.0.12 信号处理函数**
- **上游参考**：
  - `iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/function/`
  - `library-udf/src/main/java/org/apache/iotdb/library/`
- **Rust 目标文件**：
  - `rust/crates/iotdb-query/src/functions.rs`
  - `rust/crates/iotdb-query/src/tree/operators.rs`
- **实现要点**：
  1. 在 `functions.rs` 注册表模型 UDAF：**`rate(value, time)`**、**`irate(value, time)`**、**`increase(value, time)`**、**`delta(value, time)`**（遵循单调非负计数器重置语义与 IoTDB 空值规则）。
  2. 实现纯 Rust 信号处理函数（零外部 C 依赖，可引入纯 Rust `rustfft` 或实现 Radix-2/Bluestein FFT）：**`FFT`**、**`HighPass`**、**`LowPass`**、**`XCorr`**（支持 Tree/Table 查询调用）。
- **验收标准**：
  - 新增 `rust/crates/iotdb-query/tests/iotdb_2012_functions_tests.rs`，覆盖计数器重置边界、正弦波 `FFT` 主频峰值、高低通滤波衰减及两序列互相关 `XCorr` 数值断言。

#### - [x] **M3.2 实现 2.0.12 内置表值函数（TVF）：`read_tsfile`、`M4`、窗口 TVF 与趋势匹配**
- **上游参考**：
  - `iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/function/tvf/read_tsfile/`
  - `iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/udf/builtin/relational/tvf/`
- **Rust 目标文件**：
  - 新增 `rust/crates/iotdb-query/src/tvf.rs`
  - `rust/crates/iotdb-datanode/src/executor.rs`
- **实现要点**：
  1. 设计统一的 **TVF 预解析与执行框架**（在进入 DataFusion 46 前拦截 SQL:2016 `SELECT ... FROM <TVF>(ARG => ..., ...)` 语法，内部子查询交由 DataFusion 执行，输出封装为临时 `MemTable` 交回 DataFusion 执行外层 `WHERE/ORDER/LIMIT` — **此框架同时服务于 M4 的 `FORECAST(...)` TVF**）。
  2. 依次实现：
     - **`read_tsfile(filepath => '...')`**：复用 `tsfile::TsFileSequenceReader` 直读任意 `.tsfile` 文件为表结果集（注意路径安全校验，防止非授权目录遍历，要求管理员权限）；
     - **`M4(DATA => (...), TIMECOL => 'time', VALUECOL => 'v', WINDOW_SIZE => ...)`**：每窗口保留首/尾/最小/最大 4 点无损视觉降采样；
     - **窗口 TVF**：`HOP`、`TUMBLE`、`SESSION`、`CAPACITY`；
     - **时序趋势匹配 TVF**（基于 Z-normalized 欧氏距离/皮尔逊相关滑动窗口匹配）。
- **验收标准**：
  - 新增 `rust/crates/iotdb-datanode/tests/tvf_2012_tests.rs`，验证 `read_tsfile` 直查真实黄金 TsFile、`M4` 降采样保留极值点与窗口 TVF 分窗计数。

#### - [x] **M3.3 表模型 `ASOF JOIN` 与真实算子级 `EXPLAIN ANALYZE`**
- **Rust 目标文件**：
  - `rust/crates/iotdb-query/src/engine.rs`、`rust/crates/iotdb-datanode/src/executor.rs`
- **实现要点**：
  1. 预解析/重写 `t1 ASOF [LEFT] JOIN t2 ON t1.tag = t2.tag AND t1.time >= t2.time [WITHIN ...]`：基于排序归并实现 $O(N + M)$ 双指针 `AsofJoinExec`（DataFusion `ExecutionPlan` 或算子结果封装为 `MemTable`）。
  2. 升级 `EXPLAIN ANALYZE`：真实执行 DataFusion 物理计划后调用 `displayable(plan.as_ref()).indent(true)` / `metrics()` 输出每个物理算子的实际 `elapsed_compute` 与 `output_rows`。
- **验收标准**：
  - 新增 `asof_join` 与 `explain_analyze` 单元测试，验证左连接缺匹配填 `NULL`、时间差阈值过滤及 `EXPLAIN ANALYZE` 输出包含真实行数与耗时。

#### - [x] **M3.4 打通 Schema Template SQL 与 View（视图）**
- **上游参考**：
  - `iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/statement/metadata/template/`
  - `iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/statement/metadata/view/`
- **Rust 目标文件**：
  - `rust/crates/iotdb-sql/src/tree/`、`rust/crates/iotdb-sql/src/ast.rs`
  - `rust/crates/iotdb-schema/src/tree/template.rs`、`mtree.rs`
  - `rust/crates/iotdb-datanode/src/catalog.rs`、`tree_executor.rs`、`executor.rs`
- **实现要点**：
  1. Tree 侧接入 `CREATE/SHOW/SET/UNSET/DROP SCHEMA TEMPLATE` 与 `SHOW PATHS SET/USING SCHEMA TEMPLATE` + 对应 Thrift `createSchemaTemplate`/`setSchemaTemplate` RPC，复用现有 `iotdb-schema/src/tree/template.rs`。
  2. Tree Logical View（`CREATE/ALTER/DROP/SHOW VIEW`）与 Table View（`CREATE [OR REPLACE] VIEW ... AS SELECT ...`、注意 2.0.12 反引号特殊字符转义）：持久化视图定义并在查询规划阶段透明展开。
- **验收标准**：
  - 新增 `rust/crates/iotdb-datanode/tests/template_and_view_tests.rs`，验证模板挂载后自动激活序列、表视图/树视图查询与持久化重启恢复。

#### - [x] **M3.5 运维管理 SQL：`LOAD '<tsfile>'`、`SHOW DISK_USAGE`、Quota 限流配额与配置热加载**
- **Rust 目标文件**：
  - `rust/crates/iotdb-datanode/src/load_export.rs`、`tree_executor.rs`、`executor.rs`、`guard.rs`
- **实现要点**：
  1. 接入 `LOAD '<path>' [ON_SUCCESS='delete|none'] [DATABASE_LEVEL=N]` SQL，复用 `load_tsfile_into_tree` 并实现 2.0.12 降级策略（硬链接失败回退拷贝；支持已有 `root.` 前缀库名；支持高负载降级）。
  2. 接入 `SHOW DISK_USAGE FROM root.**`（注意不要在持有 `DataRegion` 锁时阻塞 Compaction，修复上游 2.0.12 同款 hang 风险）。
  3. 接入基础 `SET/SHOW SPACE QUOTA`（按库统计磁盘字节上限触发只读保护）与 `LOAD CONFIGURATION`（热重读 `iotdb-system.properties` 动态更新 `slow_query_ms`/`memtable_flush_mb`/`memory_budget_mb`）。
- **验收标准**：
  - 新增 `rust/crates/iotdb-datanode/tests/ops_load_quota_tests.rs`。

---

### Milestone 4（P1）：AINode 全链路打通与官方 Python 实机联调

> 已通过源码级架构审查，所有 7 项协议与环境风险已内化到下列 4 个原子任务中。

#### - [x] **M4.1 `ThriftAINodeClient`、`TsBlock` 黄金字节互操作与纯 Rust 统计预测升级**
- **上游参考**：
  - `iotdb-protocol/thrift-ainode/src/main/thrift/ainode.thrift`
  - `iotdb-core/ainode/iotdb/ainode/core/rpc/service.py`、`handler.py`
  - `iotdb-core/ainode/iotdb/ainode/core/util/serde.py`
  - `iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/queryengine/plan/udf/ForecastTimeUtils.java`
- **Rust 目标文件**：
  - `rust/crates/iotdb-datanode/Cargo.toml`（将 `iotdb-plugin-host` 从 `dev-dependencies` 提升至 `dependencies`）
  - 新增 `rust/crates/iotdb-datanode/src/ainode_client.rs`
  - `rust/crates/iotdb-plugin-host/src/ainode.rs`
- **实现要点**：
  1. `ThriftAINodeClient` 使用带显式超时（连接 `3s`、推理 `60s`）的同步 `std::net::TcpStream`（+ 可选 `rustls`）+ 4 字节 Framed 头 + `TBinaryProtocol`（支持切换 `TCompactProtocol`），封装 `IAINodeRPCService` 全部 10 个 RPC；优雅处理上游 [inference_manager.py](../../iotdb-core/ainode/iotdb/ainode/core/manager/inference_manager.py#L244-L246) 异常分支返回 `b""` 导致的断连，映射为 `AiNodeInternalError (1599)`。
  2. 打包 `TForecastReq.inputData` / `TInferenceReq.dataset` 前强制校验：仅允许 `INT32/INT64/FLOAT/DOUBLE`、不允许 `NULL`（报错或前向填充）、截断至最多 `2880` 点；解析返回的 `DOUBLE` `TsBlock` 后由 `ForecastTimeCalculator` 推算并回填预测时间戳。
  3. 升级 `BuiltinForecastBackend`（零外部依赖兜底）：新增最小二乘 OLS 线性外推、Holt 双指数平滑、季节 Naive。
- **验收标准**：
  - 新增 `rust/crates/iotdb-datanode/tests/ainode_thrift_client_tests.rs`：内置 Mock Framed Thrift `IAINodeRPCService` 服务端覆盖 10 个 RPC、超时重试、断连容错，并对照 `serde.py` 格式校验 `TsBlock` 字节级双向解码。

#### - [x] **M4.2 ConfigNode `10710` 协议多路复用（JSON + Thrift）与 AINode 持久化注册探活**
- **上游参考**：
  - `iotdb-core/ainode/iotdb/ainode/core/ai_node.py`、`client.py`
- **Rust 目标文件**：
  - `rust/crates/iotdb-confignode/Cargo.toml`（引入 `iotdb-thrift`）、`state_machine.rs`、`rpc.rs`
  - `rust/crates/iotdb-datanode/src/main.rs`、`cluster.rs`、`metrics.rs`
- **实现要点**：
  1. ConfigNode `10710` 读出 4 字节帧后按首字节嗅探：`0x7B`/`0x22` 走现有 JSON `ConfigControlServer`；`0x80`/`0x82` 走 Thrift `IConfigNodeRPCService`，实现 `registerAINode`、`restartAINode`、`removeAINode`，非 Leader 时返回 `TSStatus(400, redirectNode=TEndPoint)` 让官方 Python AINode 自动切主重试。
  2. `ClusterState` 持久化 `ai_nodes` 与 `models`（随 `cluster_state.json` 快照）；ConfigNode Leader 后台定时调用 `getAIHeartbeat` 探活并在超时后置 `Unknown`。
  3. `iotdb-datanode` 新增 `--ainode-endpoint <host:port>`（单机直连）；Prometheus 新增 `iotdb_rust_ainodes_running` 与推理耗时/计数指标。
- **验收标准**：
  - 集成测试验证 JSON DataNode 客户端与 Thrift AINode 注册客户端共用 `10710` 互不冲突，支持非 Leader 重定向与失联探活。

#### - [x] **M4.3 双方言 AINode 管理 SQL（节点/设备/模型生命周期）**
- **上游参考**：
  - `iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/sql/ast/{CreateModel,DropModel,LoadModel,UnloadModel,ShowModels,ShowAINodes,RemoveAINode}.java`
- **Rust 目标文件**：
  - `rust/crates/iotdb-sql/src/tree/`、`rust/crates/iotdb-sql/src/ast.rs`、`parser.rs`
  - `rust/crates/iotdb-datanode/src/tree_executor.rs`、`executor.rs`、`rest.rs`
- **实现要点**：
  - Tree 与 Table 双方言均支持：`SHOW AINODES`（同步融入 `SHOW CLUSTER`）、`REMOVE AINODE <id>`、`SHOW AI_DEVICES`、`CREATE MODEL <id> USING URI '<uri>'`、`DROP MODEL <id>`、`SHOW MODELS [<id>]`、`LOAD MODEL <id> TO DEVICES '<d1>', ...`、`UNLOAD MODEL <id> FROM DEVICES '<d1>', ...`、`SHOW LOADED MODELS ['<d1>', ...]`，全部接入 RBAC 鉴权并在集群模式下路由至 AINode + ConfigNode Leader。
- **验收标准**：
  - 通过 Thrift RPC 与 REST `/rest/v2/query`、`/rest/table/v1/query` 全部验证上述 9 类语句。

#### - [x] **M4.4 Tree `CALL INFERENCE` / `forecast()` + Table `FORECAST()` TVF + WSL2 官方 Python 实机联调**
- **上游参考**：
  - `iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/queryengine/plan/relational/function/tvf/ForecastTableFunction.java`
  - `iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/queryengine/plan/udf/UDTFForecast.java`
- **Rust 目标文件**：
  - `rust/crates/iotdb-datanode/src/tree_executor.rs`、`executor.rs`
  - `rust/crates/iotdb-query/src/tvf.rs`、`tree/operators.rs`
  - `rust/deploy/docker-compose-cluster.yml`（新增可选 `ainode` profile 服务）
- **实现要点**：
  1. Tree 侧打通 `CALL INFERENCE(<model_id>, "<select_sql>", window=tail(N)|head(N)|count(N), generateTime=true, outputLength=96)` 与 `SELECT forecast(s1, 'MODEL_ID'='...', 'OUTPUT_LENGTH'='...', 'PRESERVE_INPUT'='...') FROM root.db.d1`。
  2. Table 侧基于 M3.2 的 TVF 预解析框架打通 `SELECT * FROM FORECAST(TARGETS => (...), MODEL_ID => '...', OUTPUT_LENGTH => 96, TIMECOL => 'time', PRESERVE_INPUT => true, OUTPUT_INTERVAL => ..., MODEL_OPTIONS => '...')`，支持 `PARTITION BY` 多设备分组与 `is_input BOOLEAN` 输出列。
  3. **WSL2 官方 Python AINode 实机联调**：因 WSL2 宿主机为 Python 3.12 而上游强约束 `python >=3.11,<3.12`，在 WSL2 用 **`python:3.11-slim` Docker 容器**安装 CPU 版 PyTorch + `sktime` 运行官方 `iotdb-core/ainode`（复用仓库预生成的 `iotdb/thrift/ainode/`），与 Rust ConfigNode + DataNode 在同一 Docker 网络联调：真机跑通 `registerAINode`、`SHOW AINODES`、`SHOW AI_DEVICES`、`SHOW MODELS`（展示 `arima`/`exponential_smoothing`/`holtwinters`/`naive_forecaster`/`stl_forecaster`/`timer_xl`/`sundial`）、真实 `sktime` 模型 `FORECAST` 返回预测曲线，并在完成后彻底清理容器与镜像。
- **验收标准**：
  - 单机零依赖测试（纯 Rust 兜底）+ WSL2 官方 Python AINode 真机联调报告全绿 + `check.ps1` `CHECK_EXIT=0`。

---

### Milestone 5（P1/P2）：数据流与插件生态全面接入服务端

#### - [x] **M5.1 Pipe 数据同步全链路接入（采集、传输、接收端与 2.0.12 容错特性）**
- **上游参考**：
  - `iotdb-core/datanode/src/main/java/org/apache/iotdb/db/pipe/`
  - `iotdb-protocol/thrift-datanode/src/main/thrift/client.thrift`（`sendPipeData`、`sendFile`）
- **Rust 目标文件**：
  - `rust/crates/iotdb-plugin-host/src/pipe.rs`、`pipe_protocol.rs`
  - `rust/crates/iotdb-datanode/src/rpc.rs`、`storage_engine.rs`、`tree_executor.rs`、`executor.rs`
  - `rust/crates/iotdb-confignode/src/state_machine.rs`
- **实现要点**：
  1. 接入 SQL：`CREATE/START/STOP/DROP/SHOW PIPE`、`SHOW CREATE PIPE <name>`（`DROP PIPE` 遵循 2.0.12 不阻塞等待 Sink 返回、确保彻底清理）。
  2. 挂载实时写入（Tablet）与历史 TsFile（结合 `TsFileManager::pin_file` 防 Compaction 误删）采集器，实现 2.0.12 的 `**` 通配符快速匹配、TsFile 解析 Checkpoint 断点续传、单 Pipe 内存配额与在途 TsFile 限流、以及接收端不可用/磁盘满时的指数退避与熔断。
  3. 在 `rpc.rs` 实现 Receiver 端 `handshake`、`sendPipeData`、`sendFile`，支持两个独立 `uu-iotdb` 实例之间实时+历史双向同步。
- **验收标准**：
  - 新增 `rust/crates/iotdb-datanode/tests/pipe_live_sync_e2e_tests.rs`：启动源/目标两台真实 TCP DataNode，创建 Pipe，验证历史 TsFile + 实时写入增量端到端同步、断网退避与重连续传。

#### - [x] **M5.2 Subscription 流式发布/订阅接入**
- **上游参考**：`iotdb-core/datanode/src/main/java/org/apache/iotdb/db/subscription/`
- **Rust 目标文件**：`rust/crates/iotdb-plugin-host/src/subscription.rs`、`rust/crates/iotdb-datanode/src/rpc.rs`、`tree_executor.rs`、`executor.rs`
- **实现要点**：接入 `CREATE/DROP/SHOW TOPIC`、`SHOW CREATE TOPIC`、`SHOW SUBSCRIPTIONS` SQL 与订阅拉取/ACK 协议（基于 M5.1 的 Pipe 采集管线复用事件流）。
- **验收标准**：新增 `subscription_e2e_tests.rs`，覆盖消费者组订阅、消费偏移确认与断线重消费。

#### - [x] **M5.3 Trigger（触发器）与 UDF/UDAF/UDTF SQL 接入**
- **上游参考**：`iotdb-core/datanode/src/main/java/org/apache/iotdb/db/trigger/`、`iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/transformation/dag/udf/`
- **Rust 目标文件**：`rust/crates/iotdb-plugin-host/src/{trigger.rs,udf.rs}`、`rust/crates/iotdb-datanode/src/{tree_write.rs,tree_executor.rs,executor.rs}`
- **实现要点**：
  1. 接入 `CREATE/DROP/SHOW TRIGGERS` SQL，将 `TriggerEngine` 挂载至 Tree/Table 写入前/后置钩子（含超时保护避免慢 Trigger 拖垮写入）。
  2. 接入 `CREATE/DROP/SHOW FUNCTIONS` SQL，支持内置原生 Rust 函数库注册及动态库/WASM/可选 JNI 扩展。
- **验收标准**：新增 `trigger_and_udf_sql_tests.rs`。

#### - [x] **M5.4 Continuous Query（CQ 连续查询）**
- **Rust 目标文件**：`rust/crates/iotdb-sql/src/tree/`、`rust/crates/iotdb-datanode/src/tree_executor.rs`、新增 `cq.rs`
- **实现要点**：支持 `CREATE CONTINUOUS QUERY <id> RESAMPLE EVERY <interval> FOR <range> BEGIN SELECT ... INTO ... END`、`DROP/SHOW CONTINUOUS QUERIES`，持久化 CQ 元数据并由 Tokio 后台调度器定时触发 `execute_tree_advanced_query_sql` 回写目标序列。
- **验收标准**：新增 `continuous_query_tests.rs`。

---

### Milestone 6（P2）：企业级安全、存储高级特性与工具链对等

#### - [x] **M6.1 TsFile 透明静态加密（AES/SM4）、`OBJECT` 大对象类型、分层存储与 Last Cache 细粒度开关**
- **Rust 目标文件**：
  - `rust/crates/tsfile/src/`（新增 `encrypt.rs`，在 Chunk/Page 层支持可选 AES-128-CTR / SM4 透明加解密并保留头部加密算法标识）
  - `rust/crates/iotdb-storage/src/`（新增热/温/冷多目录策略 `TieredStoragePolicy`、按库/表粒度的 Last Cache 开关及失效通知）
  - `rust/crates/iotdb-datanode/src/`（打通 `OBJECT` 二进制大对象列端到端读写）
- **验收标准**：新增加密 TsFile 读写与错误密钥拒绝测试、`OBJECT` 读写测试及冷热目录迁移单测。

#### - [x] **M6.2 企业认证（TLS 证书热重载 / LDAP）与 `iotdb-tools` 完整批处理工具集**
- **Rust 目标文件**：
  - `rust/crates/iotdb-datanode/src/tls.rs`（`ResolvesServerCert` 动态文件监控热重载证书，零重启轮换 TLS）与 `auth.rs`（可选 LDAP 外部认证插件接口）
  - `rust/crates/iotdb-tools/src/main.rs`（补齐 `import-data`、`export-data`、`load-tsfile`、`import-schema`、`export-schema` 子命令与交互式 `shell` 命令补全/格式化表格输出）
- **验收标准**：新增 TLS 热替换不停服连接测试与 `iotdb-tools` 全子命令端到端 CLI 测试。

---

## 3. 本地开发与验证环境速查（供后续 AI 工具参考）

| 环境 | 规格与用途 | 关键命令 |
|---|---|---|
| **Windows 宿主机** | 主开发与快速单元测试环境（PowerShell 5.1，禁止 `&&`/`||`） | `powershell -NoProfile -ExecutionPolicy Bypass -File rust\scripts\check.ps1` |
| **WSL2 `Ubuntu-24.04`** | 12 核 / 15.8 GiB 内存 / 941 GB 磁盘，已装 Docker `29.1.3` + Compose `v5.0.1`；用于 Linux 发布镜像构建、6 容器 3C3D 混沌测试、以及 `python:3.11-slim` 官方 Python AINode 实机联调 | `wsl -d Ubuntu-24.04 -- bash -c ...`（从 PowerShell 传多行脚本建议 Base64 编码避免引号与 `\r` 转义坑） |
| **GitHub Actions CI** | `.github/workflows/rust-ci.yml` & `release.yml`（Linux/Windows/macOS 全矩阵 + 官方 JDBC 冒烟 + Docker 发布） | 推送 `main` 自动触发 CI；推送 `vX.Y.Z` tag 自动触发全平台 Release |

> **给后续 AI 工具的启动指令提示**：当用户说“按计划继续推进”时，请直接定位本文件第一个未勾选（`- [ ]`）的任务（或用户指定的任务编号，如 `M4.1`），先阅读列出的上游参考源码确认语义，再实施编码、补测试、跑通 `check.ps1`、更新勾选框与 `CHANGELOG.md` 并同步推送至 `uu_iotdb`。
