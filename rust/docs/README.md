# Apache IoTDB 2.0.12 — Rust Edition 运维与架构手册

## 1. 架构总览（13 个 Workspace Crate）

| Crate | 定位 | 核心职责 |
|-------|------|----------|
| `tsfile` | 存储文件格式 | TsFile 2.5.0（v3/v4）全类型编解码、6 种压缩算法、Statistics、BloomFilter、非对齐/对齐/表模型读写与崩溃恢复 |
| `iotdb-common` | 公共基础 | `TSStatusCode`（完整 2.0.12 错误码）、`PartialPath`、时间分区计算、`iotdb-system.properties` 解析 |
| `iotdb-plan-serde` | 写路径序列化 | `InsertRow/Rows/Tablet`、`RelationalInsert*`、`DeleteData` WAL 与 RPC 逐字节兼容编解码 |
| `iotdb-wal` | 预写日志 | 兼容 Java `WALByteBuffer` 帧格式、顺序读写、崩溃截断恢复与检查点 |
| `iotdb-storage` | 存储引擎 | `DataRegion`、顺序/乱序 `MemTable`、`.mods`/`.mods2` 删除、TsFile 刷盘与合并 |
| `iotdb-schema` | 树模型元数据 | Arena 索引 `MTree`、`tlog.txt` 标签倒排索引、`mlog.bin`/`mtree-1.snapshot`、Schema Template |
| `iotdb-consensus` | 共识层 | `SimpleConsensus`、`Raft`（`redb` 持久化 + 100 轮混沌验证）、`IoTConsensus`（多主异步复制 + WAL 水位回收） |
| `iotdb-confignode` | 控制面 | 3 节点 ConfigNode Raft、心跳探活、BKDR/时间分区、贪心均衡器、`redb` 可恢复 `ProcedureExecutor` |
| `iotdb-thrift` | 协议桩 | 基于 `pilota-build` 由官方 7 份 `.thrift` IDL 自动生成 Binary/Compact 协议类型 |
| `iotdb-sql` | 双模型解析器 | 表模型 SQL（98.30% 语料通过率）与树模型 SQL（98.60% 语料通过率）词法/语法解析 |
| `iotdb-query` | 查询引擎 | 表模型 DataFusion 46 引擎 + 分布式流式 `UnionExec` Exchange + 树模型 `ALIGN BY DEVICE`/窗口/FILL/LAST/INTO |
| `iotdb-plugin-host` | 生态插件宿主 | 懒加载 JVM 探测、隔离 JAR 作用域、Arrow IPC 零拷贝桥接、UDF/`library-udf`、Trigger、Pipe、Subscription、AINode |
| `iotdb-datanode` | 数据节点服务 | 单机/集群 Thrift RPC、表/树双模型执行、RBAC 权限认证、REST（v1/v2/Table v1）、MQTT 3.1.1、LOAD/CSV、Prometheus `/metrics` |
| `iotdb-tools` | 运维诊断工具 | `tsfile-dump`、`wal-dump`、`storage-dump`、`upgrade-check`、`backup-metadata`、`rollback-metadata`、`cluster-verify` |

## 2. 快速启动与部署

### 单机启动（零 JRE 依赖）
```powershell
# 构建发行包
powershell -ExecutionPolicy Bypass -File rust/scripts/package-release.ps1

# 启动 DataNode（默认 6667 RPC，可选 --config 与 --metrics-address）
./sbin/iotdb-datanode --data-dir ./data --config ./conf/iotdb-system.properties --metrics-address 0.0.0.0:9091
```

### 容器化部署
```bash
docker build -f rust/Dockerfile -t apache-iotdb-rust:2.0.12 .
docker run -d -p 6667:6667 -p 18080:18080 -p 1883:1883 -p 9091:9091 apache-iotdb-rust:2.0.12
```

## 3. 性能基准对比（Release vs Java IoTDB 2.0.12 单机）

| 指标 | Rust DataNode | Java IoTDB 2.0.12 | 提升倍数 |
|------|--------------|-------------------|----------|
| 冷启动就绪耗时 | 2,131 ms | 22,356 ms | **10.5x 更快** |
| 写入 + 刷盘耗时 | 1,077 ms | 3,240 ms | **3.0x 更快** |
| 聚合查询耗时 | 787 ms | 1,570 ms | **2.0x 更快** |
| 常驻内存（RSS） | 22.7 MB | 1,143.3 MB | **50.4x 更低** |

## 4. 相关文档索引

- 兼容性矩阵：[compatibility-matrix.md](compatibility-matrix.md)
- 在线迁移与回退手册：[migration-runbook.md](migration-runbook.md)
- 插件与扩展开发指南：[plugin-dev-guide.md](plugin-dev-guide.md)
- 已知不兼容项清单：`rust/porting/INCOMPATIBLE.md`
