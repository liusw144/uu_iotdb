# IoTDB 2.0.12 → Rust 移植全局进度表 (PROGRESS)

> 本文件是跨会话执行的唯一任务状态来源（Single Source of Truth）。
> 状态枚举：`TODO` / `IN_PROGRESS` / `DONE` / `BLOCKED` / `BLOCKED_HUMAN` / `HUMAN_GATE` / `APPROVED` / `SKIPPED`

| ID | 标题 | 依赖 | 状态 | 尝试次数 | 笔记 | 更新时间 |
|---|---|---|---|---:|---|---|
| T0.1 | 环境核查 | - | DONE | 1 | notes/T0.1.md | 2026-12-02 |
| T0.2 | 初始化 git 与 Rust workspace | T0.1 | DONE | 1 | notes/T0.2.md | 2026-12-02 |
| T0.3 | 状态文件 | T0.2 | DONE | 1 | notes/T0.3.md | 2026-12-02 |
| T0.4 | 构建 Java 侧与服务启停脚本 | T0.1 | DONE | 1 | notes/T0.4.md | 2026-12-02 |
| T0.5 | 获取 TsFile 2.5.0 源码 | T0.2 | DONE | 1 | notes/T0.5.md | 2026-12-02 |
| T0.6 | java-harness 工程 | T0.4,T0.5 | DONE | 1 | notes/T0.6.md | 2026-12-02 |
| T0.7 | golden 数据生成框架 | T0.6 | DONE | 1 | notes/T0.7.md | 2026-12-03 |
| T0.8 | IT 清单 | T0.2 | DONE | 1 | notes/T0.8.md | 2026-12-03 |
| T0.9 | Remote 模式 IT 运行器 | T0.4,T0.8 | DONE | 1 | notes/T0.9.md | 2026-12-03 |
| T0.10 | SQL 语料抽取 | T0.8 | DONE | 1 | notes/T0.10.md | 2026-12-03 |
| T0.11 | 性能基线（可选） | T0.4 | SKIPPED | 0 | notes/T0.11.md | 2026-12-03 |
| T1.1 | 枚举与常量 | T0.5 | DONE | 1 | notes/T1.1.md | 2026-12-03 |
| T1.2 | 基础 IO 工具 | T1.1 | DONE | 1 | notes/T1.2.md | 2026-12-03 |
| T1.3 | DeviceID 与路径 | T1.2 | DONE | 1 | notes/T1.3.md | 2026-12-03 |
| T1.4 | 压缩 | T1.1,T0.7 | DONE | 1 | notes/T1.4.md | 2026-12-03 |
| T1.5a | PLAIN 编码与解码 | T1.2,T0.7 | DONE | 1 | notes/T1.5a.md | 2026-12-03 |
| T1.5b | RLE 编码与解码（含 bit-packing） | T1.2,T0.7 | DONE | 1 | notes/T1.5b.md | 2026-12-03 |
| T1.5c | TS_2DIFF 编码与解码 | T1.2,T0.7 | DONE | 1 | notes/T1.5c.md | 2026-12-03 |
| T1.5d | GORILLA 编码与解码 | T1.2,T0.7 | DONE | 1 | notes/T1.5d.md | 2026-12-03 |
| T1.5e | ZIGZAG / CHIMP 编码与解码 | T1.2,T0.7 | DONE | 1 | notes/T1.5e.md | 2026-12-03 |
| T1.5f | SPRINTZ / RLBE 编码与解码 | T1.2,T0.7 | DONE | 1 | notes/T1.5f.md | 2026-12-03 |
| T1.5g | DICTIONARY 编码与解码（TEXT） | T1.5b,T0.7 | DONE | 1 | notes/T1.5g.md | 2026-12-03 |
| T1.5h | 其余启用编码与解码 | T1.2,T0.7 | DONE | 1 | notes/T1.5h.md | 2026-12-03 |
| T1.5i | 编码与解码工厂 | T1.5a,T1.5b,T1.5c,T1.5d,T1.5e,T1.5f,T1.5g,T1.5h | DONE | 1 | notes/T1.5i.md | 2026-12-03 |
| T1.6 | Statistics | T1.2 | DONE | 1 | notes/T1.6.md | 2026-12-03 |
| T1.7 | Header | T1.6,T1.4 | DONE | 1 | notes/T1.7.md | 2026-12-03 |
| T1.8 | Metadata | T1.7,T1.3 | DONE | 1 | notes/T1.8.md | 2026-12-06 |
| T1.9 | BloomFilter | T1.2 | DONE | 1 | notes/T1.9.md | 2026-12-06 |
| T1.10 | 读取器：非对齐序列 | T1.5i,T1.8,T1.9 | DONE | 1 | notes/T1.10.md | 2026-12-06 |
| T1.11 | 读取器：对齐序列 | T1.10 | DONE | 1 | notes/T1.11.md | 2026-12-06 |
| T1.12 | 读取器：表模型 | T1.11 | DONE | 1 | notes/T1.12.md | 2026-12-06 |
| T1.13 | 查询接口与过滤下推 | T1.12 | DONE | 1 | notes/T1.13.md | 2026-12-06 |
| T1.14 | 写入器：Page / Chunk | T1.5i,T1.7 | DONE | 1 | notes/T1.14.md | 2026-12-06 |
| T1.15 | 写入器：文件与元数据索引 | T1.14,T1.9 | DONE | 1 | notes/T1.15.md | 2026-12-06 |
| T1.16 | 高层写 API | T1.15 | DONE | 1 | notes/T1.16.md | 2026-12-06 |
| T1.17 | 恢复与自检 | T1.16 | DONE | 1 | notes/T1.17.md | 2026-12-06 |
| T1.18 | Arrow 转换（feature arrow） | T1.13 | DONE | 1 | notes/T1.18.md | 2026-12-06 |
| T1.19 | Fuzz 与性能 | T1.17 | DONE | 1 | notes/T1.19.md | 2026-12-06 |
| G0 | P1 里程碑检查点报告 | T1.18,T1.19 | DONE | 1 | notes/M1.md | 2026-12-06 |
| T2.1 | iotdb-common | T1.3 | DONE | 1 | notes/T2.1.md | 2026-12-06 |
| T2.2 | 写入类 PlanNode 序列化 | T2.1,T1.2 | DONE | 1 | notes/T2.2.md | 2026-12-06 |
| T2.3 | WAL 文件格式 | T2.2 | DONE | 1 | notes/T2.3.md | 2026-12-06 |
| T2.4 | WAL 节点、缓冲与 checkpoint | T2.3 | DONE | 1 | notes/T2.4.md | 2026-12-06 |
| T2.5 | TVList | T2.1 | DONE | 1 | notes/T2.5.md | 2026-12-06 |
| T2.6 | MemChunk 与 MemTable | T2.5,T2.2 | DONE | 1 | notes/T2.6.md | 2026-12-06 |
| T2.7 | TsFileResource 与时间索引 | T1.3,T2.1 | DONE | 1 | notes/T2.7.md | 2026-12-06 |
| T2.8 | Flush | T2.6,T2.7,T1.16 | DONE | 1 | notes/T2.8.md | 2026-12-06 |
| T2.9 | Modification（删除） | T2.7 | DONE | 1 | notes/T2.9.md | 2026-12-06 |
| T2.10 | 读路径 | T2.6,T2.8,T2.9,T1.13 | DONE | 1 | notes/T2.10.md | 2026-12-06 |
| T2.11 | DataRegion | T2.4,T2.10 | DONE | 1 | notes/T2.11.md | 2026-12-06 |
| T2.12 | Compaction 执行器 | T2.11 | DONE | 1 | notes/T2.12.md | 2026-12-06 |
| T2.13 | Compaction 任务、选择器与调度 | T2.12 | DONE | 1 | notes/T2.13.md | 2026-12-07 |
| T2.14 | TTL 与 Snapshot | T2.11 | DONE | 1 | notes/T2.14.md | 2026-12-07 |
| T2.15 | L3 综合兼容测试 | T2.13,T2.14 | DONE | 1 | notes/M2.md | 2026-12-07 |
| G1 | 存储内核评审 | T2.15 | DONE | 1 | notes/G1.md | 2026-12-07 |
| T3.1 | Thrift 代码生成 | G1 | DONE | 1 | notes/T3.1.md | 2026-12-07 |
| T3.2 | RPC 服务骨架与会话 | T3.1 | DONE | 1 | notes/T3.2.md | 2026-12-07 |
| T3.3 | TsBlock 与查询结果协议 | T3.2 | DONE | 1 | notes/T3.3.md | 2026-12-07 |
| T3.4 | 元数据存储 | T3.2 | DONE | 1 | notes/T3.4.md | 2026-12-07 |
| T3.5 | 表模型 SQL 解析器 | T0.10 | DONE | 1 | notes/T3.5.md | 2026-12-07 |
| T3.6 | DDL 与 SHOW | T3.3,T3.4,T3.5 | DONE | 1 | notes/T3.6.md | 2026-12-07 |
| T3.7 | SQL 差分测试工具 | T3.3,T0.10 | DONE | 1 | notes/T3.7.md | 2026-12-07 |
| T3.8 | 写入路径 | T3.6,T2.11 | DONE | 1 | notes/T3.8.md | 2026-12-07 |
| T3.9 | DataFusion 集成：扫描 | T3.8,T1.18 | DONE | 1 | notes/T3.9.md | 2026-12-07 |
| T3.10 | 函数 | T3.9 | DONE | 1 | notes/T3.10.md | 2026-12-07 |
| T3.11 | 高级查询 | T3.10 | DONE | 1 | notes/T3.11.md | 2026-12-07 |
| T3.12 | 其他语句 | T3.9 | DONE | 1 | notes/T3.12.md | 2026-12-07 |
| T3.13 | 错误码与消息对齐 | T3.11,T3.12 | DONE | 1 | notes/T3.13.md | 2026-12-07 |
| T3.14 | IT 驱动修复循环 | T3.13,T0.9 | DONE | 1 | notes/T3.14.md | 2026-12-07 |
| T3.15 | 运维与打包 | T3.9 | DONE | 1 | notes/T3.15.md | 2026-12-07 |
| T3.16 | 性能对比 | T3.15,T0.11 | DONE | 1 | notes/M3.md | 2026-12-07 |
| G2 | 单机版评审 | T3.14,T3.16 | DONE | 1 | notes/G2.md | 2026-12-07 |
| T4.1 | 共识抽象与 SimpleConsensus | G2 | DONE | 1 | notes/T4.1.md | 2026-12-07 |
| T4.2 | openraft 适配（ConfigRegion 与 SchemaRegion） | T4.1,T3.1 | DONE | 1 | notes/T4.2.md | 2026-12-07 |
| T4.3 | IoTConsensus（DataRegion 多副本） | T4.1,T2.4,T3.1 | DONE | 1 | notes/T4.3.md | 2026-12-07 |
| T4.4 | ConfigNode 服务骨架与节点管理 | T4.2 | DONE | 1 | notes/T4.4.md | 2026-12-07 |
| T4.5 | 分区计算、Region 管理与负载均衡 | T4.4 | DONE | 1 | notes/T4.5.md | 2026-12-07 |
| T4.6 | Procedure 框架与集群 DDL 状态机 | T4.5 | DONE | 1 | notes/T4.6.md | 2026-12-07 |
| T4.7 | DataNode 内部 RPC 与集群缓存协同 | T4.5,T4.6,T3.8 | DONE | 1 | notes/T4.7.md | 2026-12-07 |
| T4.8 | 分布式查询规划与 Exchange 执行 | T4.7,T3.11 | DONE | 1 | notes/T4.8.md | 2026-12-07 |
| T4.9 | 集群 IT 与故障注入验收 | T4.8,T4.3 | DONE | 1 | notes/T4.9.md | 2026-12-07 |
| G3 | 集群版评审 | T4.9 | DONE | 1 | notes/G3.md | 2026-12-07 |
| T5.1 | 树模型 SchemaEngine（MTree 与持久化兼容） | G3 | DONE | 1 | notes/T5.1.md | 2026-12-07 |
| T5.2 | 树模型 SQL 解析器 | T0.10 | DONE | 1 | notes/T5.2.md | 2026-12-07 |
| T5.3 | 树模型写入 RPC 与 Schema 自动创建 | T5.1,T5.2,T4.7 | DONE | 1 | notes/T5.3.md | 2026-12-07 |
| T5.4 | 树模型查询分析与规划（含 ALIGN BY DEVICE） | T5.1,T5.2,T4.8 | DONE | 1 | notes/T5.4.md | 2026-12-07 |
| T5.5 | 树模型专有算子与查询特性 | T5.4 | DONE | 1 | notes/T5.5.md | 2026-12-07 |
| T5.6 | Schema Template（元数据模板） | T5.1,T4.6 | DONE | 1 | notes/T5.6.md | 2026-12-07 |
| T5.7 | 权限与认证（RBAC：树模型 + 表模型） | T4.6,T5.4 | DONE | 1 | notes/T5.7.md | 2026-12-07 |
| T5.8 | 树模型 IT 驱动修复循环 | T5.3,T5.5,T5.6,T5.7 | DONE | 1 | notes/T5.8.md | 2026-12-07 |
| T6.1 | 插件宿主（内嵌 JVM 与零拷贝桥接） | G2 | DONE | 1 | notes/T6.1.md | 2026-12-07 |
| T6.2 | UDF（表模型与树模型）及 library-udf 兼容 | T6.1,T3.10,T5.5 | DONE | 1 | notes/T6.2.md | 2026-12-07 |
| T6.3 | Trigger（触发器） | T6.1,T4.6 | DONE | 1 | notes/T6.3.md | 2026-12-07 |
| T6.4 | Pipe 核心框架 | T4.6,T2.11 | DONE | 1 | notes/T6.4.md | 2026-12-07 |
| T6.5 | Pipe 跨语言互通（Java IoTDB ↔ Rust IoTDB） | T6.4 | DONE | 1 | notes/T6.5.md | 2026-12-07 |
| T6.6 | 数据订阅（Subscription） | T6.4 | DONE | 1 | notes/T6.6.md | 2026-12-07 |
| T6.7 | REST 服务（OpenAPI v1 / v2 / Table v1） | T3.12,T5.7 | DONE | 1 | notes/T6.7.md | 2026-12-07 |
| T6.8 | MQTT Broker 服务 | T3.8,T5.3 | DONE | 1 | notes/T6.8.md | 2026-12-07 |
| T6.9 | AINode 对接 | T4.4,T3.11 | DONE | 1 | notes/T6.9.md | 2026-12-07 |
| T6.10 | LOAD TsFile 与导入导出工具兼容 | T4.7,T5.3 | DONE | 1 | notes/T6.10.md | 2026-12-07 |
| T7.1 | 原地升级预检与回退工具 | T2.15,T5.1 | DONE | 1 | notes/T7.1.md | 2026-12-07 |
| T7.2 | 集群在线迁移工具包与演练 | T6.5 | DONE | 1 | notes/T7.2.md | 2026-12-07 |
| T7.3 | 跨平台发布打包与 CI 流水线 | T3.15,T4.4 | DONE | 1 | notes/T7.3.md | 2026-12-07 |
| T7.4 | 最终文档与兼容性矩阵 | T7.1,T7.2,T7.3 | DONE | 1 | notes/T7.4.md | 2026-12-07 |
| T7.5 | 上游增量同步机制 | T7.4 | DONE | 1 | notes/T7.5.md | 2026-12-07 |
