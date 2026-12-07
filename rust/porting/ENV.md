# 本地工具链与环境检测报告 (ENV)

> 检测时间：2026-12-02T17:33:45+08:00
> 工作目录：`e:\iotdb-2.0.12`

## 1. 核心工具版本与路径

| 工具 | 状态 | 版本 | 路径 / 备注 |
|---|---|---|---|
| Rust (`rustc`) | PASS | `1.97.1 (8bab26f4f 2026-07-14)` | target: `x86_64-pc-windows-msvc` |
| Cargo (`cargo`) | PASS | `1.97.1 (c980f4866 2026-06-30)` | 已安装 `rustfmt`、`clippy` |
| Java (`java`) | PASS | OpenJDK `21.0.7+6-LTS` (Red Hat) | `JAVA_HOME=D:\software\java\jdk21`（满足 IoTDB ≥ 17 要求） |
| Maven (`mvn`) | PASS | `3.9.12` | `D:\software\apache-maven-3.9.12`，运行时绑定 JDK `21.0.7` |
| PowerShell (`pwsh`) | PASS | `7.7.0` | `C:\Users\weiw\AppData\Local\Microsoft\WindowsApps\pwsh.exe` |
| Git (`git`) | PASS | `2.55.0.windows.2` | 已配置全局 `user.name` 与 `user.email` |
| Python (`python`) | PASS | `3.14.3` | 可选工具，可用于 `client-py` 交叉验证 |
| `cargo-deny` | OPTIONAL | 未安装 | `check.ps1` 按需跳过，人工遵守 R10 许可证白名单 |

## 2. 网络连通性

| 目标 | 验证命令 | 结果 |
|---|---|---|
| crates.io | `cargo search serde --limit 3` | PASS（返回 `serde = "1.0.229"`） |
| GitHub (`apache/tsfile`) | `git ls-remote --tags https://github.com/apache/tsfile "*2.5*"` | PASS（确认存在标签 `refs/tags/v2.5.0`，commit `911a7e684e56fb2822c80009bce823e7ece0bd19`） |
| 本地 Maven 仓库 | `~/.m2/repository/org/apache/tsfile` | 已缓存 `tsfile-2.5.0.jar` 与 `common-2.5.0.jar` |

## 3. 平台与构建注意事项

- 操作系统：Windows 10 (`10.0`, `amd64`)，默认编码 `UTF-8`
- IoTDB 根 `pom.xml` 已内置 `<jdk>[17,)</jdk>` profile，自动注入 JDK 17/21 所需的 6 项 `--add-opens` 参数
- Windows 无头终端启动 Java Standalone 时需设置 `$env:IOTDB_NO_PAUSE = "1"`，避免批处理中 `TIMEOUT /T 5 /NOBREAK` 因 stdin 重定向报错退出
- Java 发行包构建产物：`distribution/target/apache-iotdb-2.0.12-all-bin.zip` 与 `apache-iotdb-2.0.12-edge-bin.zip`
- 测试运行目录：`rust/.work/java-server`（包含 `sbin/windows/{start-confignode.bat,start-datanode.bat,start-edge.bat,start-cli.bat}`），由 `rust/scripts/java-server.ps1` 统一托管

