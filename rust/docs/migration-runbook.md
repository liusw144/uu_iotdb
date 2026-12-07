# Apache IoTDB 2.0.12（Java → Rust）在线集群迁移与回退手册

## 1. 原地单机升级流程（Zero-Copy）

1. **停写并刷盘**：在 Java 2.0.12 上执行 `FLUSH`，等待所有合并任务完成。
2. **只读预检**：
   ```powershell
   iotdb-tools upgrade-check --data-dir <data_dir>
   ```
   确认输出 `"compatible": true` 且 `blocking_issues` 为空。
3. **元数据备份**：
   ```powershell
   iotdb-tools backup-metadata --data-dir <data_dir> --backup-dir <backup_dir>
   ```
4. **启动 Rust DataNode**：指向同一 `--data-dir` 与 `--config iotdb-system.properties`。
5. **一键回退**（如遇异常）：停止 Rust DataNode，执行：
   ```powershell
   iotdb-tools rollback-metadata --backup-dir <backup_dir> --data-dir <data_dir>
   ```
   随后重新拉起 Java DataNode。

## 2. 集群在线迁移流程（双写 Pipe 零停机）

1. **生成迁移计划**：
   ```powershell
   powershell -ExecutionPolicy Bypass -File rust/scripts/migrate-cluster.ps1 -Action plan -SourceHost <java-ip> -TargetHost <rust-ip> -Database root.sg
   ```
2. **启动正向全量 + 增量 Pipe**：在源 Java 集群执行 `CREATE PIPE ...` + `START PIPE ...`，利用 `PipeTransferFrame`（`T6.5`）实时同步历史 TsFile 与增量 Tablet。
3. **零差异核对**：
   ```powershell
   powershell -ExecutionPolicy Bypass -File rust/scripts/migrate-cluster.ps1 -Action verify -SourceDataDir <java-data> -TargetDataDir <rust-data> -Database root.sg
   ```
   确认 `"matched": true` 且 `diffs: []`。
4. **建立反向回滚 Pipe**（`-Action rollback`）：切流前在目标 Rust 集群配置反向增量 Pipe 指向原 Java 集群，保障灰度期间随时无损切回。
5. **业务灰度切流**：先切读流量验证查询一致，再切写流量；观察稳定后停止并删除迁移 Pipe。
