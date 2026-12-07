# 已知差异与不兼容项清单 (INCOMPATIBLE)

> 登记 Rust 实现与 Apache IoTDB 2.0.12 Java 版在协议、磁盘格式、SQL 语法、错误文案或运维接口上的任何已知差异。

| # | 模块 / 阶段 | 差异项 | 原因与影响 | 缓解方式 |
|---|---|---|---|---|
| I1 | 共识层 (P4) | ConfigRegion / SchemaRegion 采用 `openraft` 替代 Apache Ratis，Raft 日志与快照磁盘格式不兼容 | 见预置决策 `D5`/`D7`，避免引入重度 Java Ratis 日志格式包袱 | 不支持同共识组混部；跨实现集群迁移走 Pipe（`T6.5`/`T7.2`） |
| I2 | TsFile 写入器 (`T1.15`) | `TsFileMetadata.tsFileProperties` 的序列化键顺序与 Java 存在差异（导致整文件 SHA-256 不同） | Java 使用 `HashMap<String, Binary>` 按哈希桶序写入，Rust 使用 `BTreeMap` 按字典序写入；除属性区键序外，文件头、ChunkGroup、Chunk、Page、TimeseriesMetadata、MetadataIndexNode 树、BloomFilter 及文件尾长度与字节均 100% 一致 | 协议完全兼容，Java `TsFileSequenceReader` / `dump-tsfile` 与 Rust 读取器双向无损互通 |
