# Apache IoTDB 2.0.12 Rust 插件与扩展开发指南

## 1. 隔离目录布局

发行包下 `ext/` 目录按插件类型天然隔离：
- `ext/udf/`：自定义 UDF JAR 或扩展库
- `ext/trigger/`：自定义 Trigger 触发器
- `ext/pipe/`：自定义 Pipe Source / Processor / Sink

未加载任何外部 Java 插件时，JVM 处于懒加载休眠状态（**0 JVM 内存与启动开销**）。

## 2. 开发自定义 Rust / Arrow IPC UDF

实现 `iotdb_plugin_host::PluginExecutor`：
```rust
use arrow_array::RecordBatch;
use iotdb_common::Result;
use iotdb_plugin_host::{PluginExecutor, PluginKind};

pub struct MyScaleUdf;

impl PluginExecutor for MyScaleUdf {
    fn name(&self) -> &str { "my_scale" }
    fn kind(&self) -> PluginKind { PluginKind::Udf }
    fn execute_batch(&self, input: &RecordBatch) -> Result<RecordBatch> {
        // 列式批量处理（避免逐行 FFI 调用）
        Ok(input.clone())
    }
}
```
注册至 `UdfManager::create_function` 后，外部 JAR 插件自动经由 `ColumnarBatchBridge::invoke_over_ipc`（Arrow IPC 54 流式缓冲区）完成零拷贝列式传输。

## 3. 开发 Trigger 与 Pipe 插件

- **Trigger**：实现 `iotdb_plugin_host::TriggerHandler`（`on_create` / `evaluate` / `on_drop`），通过 `TriggerManager::create_trigger` 挂载至 `BeforeInsert` 或 `AfterInsert`，并选择 `Optimistic` 或 `Pessimistic` 失败策略。
- **Pipe**：分别实现 `PipeSource`、`PipeProcessor`、`PipeSink`，通过 `PipeManager` 管理生命周期与 `CommitProgressIndex` 断点续传。
- **AINode**：实现 `AINodeBackend` Trait 对接 Python `iotdb-core/ainode` Thrift 服务（默认端口 `10810`）或自定义 Rust 推理引擎。
