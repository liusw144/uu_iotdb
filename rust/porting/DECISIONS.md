# 架构与实现决策记录 (DECISIONS)

## 预置决策（继承自 `RUST_PORTING_AI_PLAN.md` 第 2 节）

| ID | 决策 | 取值 | 日期 |
|---|---|---|---|
| D1 | 定位 | 协议兼容（Thrift）+ 磁盘格式兼容（TsFile/WAL/mods/resource）的新内核；不兼容项登记在 `rust/porting/INCOMPATIBLE.md` | 2026-12-02 |
| D2 | 模型优先级 | 先表模型（P3），树模型放在 P5 | 2026-12-02 |
| D3 | 查询引擎 | `datafusion` + `arrow`（版本固定在 workspace 中，升级需单独开任务） | 2026-12-02 |
| D4 | RPC | 先试 `volo-thrift` + `pilota-build`；`T3.1` 的 PoC 如果不通过，回退到官方 `thrift` crate | 2026-12-02 |
| D5 | 共识 | 元数据和 Schema 用 `openraft`；Data Region 移植 IoTConsensus | 2026-12-02 |
| D6 | 插件 | P6 阶段采用内嵌 JVM（`jni` crate）兼容 Java 插件 | 2026-12-02 |
| D7 | 混部 | 不支持 Java 节点和 Rust 节点混合组成集群 | 2026-12-02 |
| D8 | 异步运行时 | `tokio`（multi-thread）；CPU 密集任务用专用线程池或 `rayon`，禁止在 async 上下文里阻塞 | 2026-12-02 |
| D9 | 错误处理 | 库 crate 用 `thiserror`，二进制 crate 用 `anyhow`；错误码统一映射到 `TSStatusCode` | 2026-12-02 |
| D10 | 日志和指标 | `tracing`；`prometheus` | 2026-12-02 |
| D11 | 字节序 | 与 Java 一致：**大端（big-endian）**，除非 Java 源码明确使用小端 | 2026-12-02 |
| D12 | JNI 试点 | 默认跳过，人类要求时再做 | 2026-12-02 |

---

## 执行期新增决策

| ID | 关联任务 | 决策与原因 | 日期 |
|---|---|---|---|
| D13 | T0.2 | 根 `.gitignore` 原有规则默认忽略了 `*.csv`、`*.txt` 与 `*.tsfile`，通过末尾追加 `!rust/porting/**` 与 `!rust/compat/{golden,expected,sql-corpus}/**` 显式放行状态与测试资产，不改动 Java 侧原有规则 | 2026-12-02 |
| D14 | T0.2 | Workspace 所有成员统一声明 `java-compat` feature（无 JVM 测试的 crate 声明为空 feature 或向下透传），确保 `cargo clippy/test --workspace --features java-compat` 全工作区一致运行 | 2026-12-02 |
| D15 | T1.5f | Java `SprintzDecoder.hasNext` 存在 `currentCount < Block_size (8)` 而非 `decodeSize (9)` 的边界瑕疵（无已知点数循环时会在 `9*k` 末尾少判断最后 1 项；真实 TsFile `PageReader` 因按 `PageHeader` 点数循环而不受影响）；Rust `SprintzDecoder::has_next` 使用 `current_count < decode_size` 修复该判断，同时编码字节流与解码值保持 100% 对齐 | 2026-12-03 |
