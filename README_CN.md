# UU-IoTDB — Independent Rust Implementation Compatible with Apache IoTDB® 2.0.12

[English](README.md) | **简体中文**

[![Rust CI](https://github.com/liusw144/uu_iotdb/actions/workflows/rust-ci.yml/badge.svg)](https://github.com/liusw144/uu_iotdb/actions/workflows/rust-ci.yml)
[![Release](https://img.shields.io/github/v/release/liusw144/uu_iotdb)](https://github.com/liusw144/uu_iotdb/releases)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.85%2B-orange.svg)](https://www.rust-lang.org)
[![Platforms](https://img.shields.io/badge/platforms-Win%20x64%20%7C%20Linux%20x64%20%7C%20ARM64%20%7C%20RISC--V%2064-brightgreen.svg)](https://github.com/liusw144/uu_iotdb/releases)

> **非官方实现与商标声明（Disclaimer）**：本项目（**UU-IoTDB**）是一个独立的开源 Rust 时序数据库实现，兼容 Apache IoTDB® 2.0.12 与 Apache TsFile™ 2.5.0 的存储格式与通信协议，**与 Apache Software Foundation（ASF）无任何官方隶属、赞助或背书关系**。`Apache®`、`Apache IoTDB®`、`IoTDB` 与 `TsFile` 均为 Apache Software Foundation 在美国及/或其他国家的注册商标或商标。

**UU-IoTDB** 是基于 Rust 独立重构的高性能时序数据库实现，**零 JRE 依赖**，与 Apache IoTDB 2.0.12 在 **TsFile 2.5.0（v3/v4）存储格式、WAL/Mods 文件、Thrift RPC（Binary & Compact）、REST OpenAPI（v1/v2/Table v1）、MQTT 3.1.1、Pipe 跨语言同步协议与 RBAC MD5 认证**上保持高度兼容。

## 核心性能对比（单机 Release vs Java IoTDB 2.0.12）

| 指标 | UU-IoTDB (Rust) | Apache IoTDB 2.0.12 (Java) | 提升倍数 |
|------|-----------------|----------------------------|----------|
| 冷启动就绪耗时 | **2,131 ms** | 22,356 ms | **10.5x 更快** |
| 写入 + 刷盘耗时 | **1,077 ms** | 3,240 ms | **3.0x 更快** |
| 聚合查询耗时 | **787 ms** | 1,570 ms | **2.0x 更快** |
| 常驻内存（RSS） | **22.7 MB** | 1,143.3 MB | **50.4x 更低** |

## 功能特性总览

- **双模型存储与查询**：完整支持 **表模型（Table Model，基于 Apache DataFusion 46）** 与 **树模型（Tree Model，Arena 索引 MTree + `ALIGN BY DEVICE` / `GROUP BY` / 事件窗口 / `FILL` / `SELECT LAST` / `SELECT INTO` / Schema Template）**。
- **分布式集群架构**：内置 `iotdb-confignode`（Raft 元数据共识、心跳探活、BKDR/时间分区、贪心均衡、可恢复 `ProcedureExecutor`）与 `iotdb-datanode`（`IoTConsensus` 多副本复制、集群缓存同步、流式 `UnionExec` 分布式查询）。
- **生态与接入协议**：支持官方 Java JDBC / Session 客户端直连（Thrift Binary & Compact）、REST API（`/ping`、`/rest/v1/*`、`/rest/v2/*`、`/rest/table/v1/*`）、内嵌 MQTT 3.1.1 Broker、Prometheus `/metrics`、RBAC 双模型权限控制、UDF / `library-udf`、Trigger、Pipe 跨语言同步、Subscription 数据订阅、AINode 对接、`LOAD TsFile` 与 CSV 导入导出。
- **跨架构原生支持（x86_64 / ARM64 / RISC-V 64）**：13 个 Rust crate 零 `unsafe`、零手写汇编与架构硬编码，原生支持 `x86_64`、`aarch64` 与 **RISC-V 64 位（`riscv64gc-unknown-linux-gnu`）**，不依赖 JRE 即可在 RISC-V 服务器/边缘网关上运行。
- **平滑升级与迁移工具**：提供 `iotdb-tools`（`upgrade-check` 只读预检、`backup-metadata`/`rollback-metadata` 一键回退、`cluster-verify` 零差异核对、`tsfile-dump`/`wal-dump`/`storage-dump`）。

---

## 一、安装与构建指南（Windows & Linux）

### 1. Windows 安装与构建

#### 1.1 前置环境
- **Rust 工具链**：1.85 及以上（通过 [rustup](https://rustup.rs/) 安装，默认 `x86_64-pc-windows-msvc`）
- **C/C++ 编译工具**：Visual Studio 2022 Build Tools（勾选 *"使用 C++ 的桌面开发"*）与 `cmake`
- **Git**：用于拉取代码

#### 1.2 从源码构建（PowerShell）
```powershell
# 1. 克隆仓库
git clone https://github.com/liusw144/uu_iotdb.git
cd uu_iotdb

# 2. 编译 Release 二进制（iotdb-datanode / iotdb-confignode / iotdb-tools）
cargo build --manifest-path rust/Cargo.toml --release -p iotdb-datanode -p iotdb-confignode -p iotdb-tools

# 编译产物位于：
#   rust\target\release\iotdb-datanode.exe
#   rust\target\release\iotdb-confignode.exe
#   rust\target\release\iotdb-tools.exe
```

#### 1.3 一键打包独立发行版（Windows）
```powershell
powershell -ExecutionPolicy Bypass -File rust/scripts/package-release.ps1
# 产物目录：rust\.work\release\apache-iotdb-2.0.12-rust-x86_64-pc-windows-msvc.zip
# 解压后包含：sbin/、conf/、ext/{udf,trigger,pipe}/、data/、logs/、SHA256SUMS.txt
```

---

### 2. Linux 安装与构建（Ubuntu / Debian / RHEL / CentOS）

#### 2.1 安装系统依赖与 Rust 工具链

**Ubuntu / Debian：**
```bash
sudo apt-get update
sudo apt-get install -y build-essential pkg-config cmake git curl ca-certificates
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
source "$HOME/.cargo/env"
```

**RHEL / CentOS / Rocky / AlmaLinux：**
```bash
sudo dnf groupinstall -y "Development Tools"
sudo dnf install -y pkgconfig cmake git curl ca-certificates
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
source "$HOME/.cargo/env"
```

#### 2.2 从源码构建与安装
```bash
# 1. 克隆仓库
git clone https://github.com/liusw144/uu_iotdb.git
cd uu_iotdb

# 2. 编译 Release 二进制
cargo build --manifest-path rust/Cargo.toml --release -p iotdb-datanode -p iotdb-confignode -p iotdb-tools

# 3. （可选）安装到系统目录 /opt/uu-iotdb
sudo mkdir -p /opt/uu-iotdb/{sbin,conf,data,logs,ext/udf,ext/trigger,ext/pipe}
sudo cp rust/target/release/iotdb-datanode   /opt/uu-iotdb/sbin/
sudo cp rust/target/release/iotdb-confignode /opt/uu-iotdb/sbin/
sudo cp rust/target/release/iotdb-tools      /opt/uu-iotdb/sbin/
sudo cp iotdb-core/node-commons/src/assembly/resources/conf/iotdb-system.properties /opt/uu-iotdb/conf/
```

---

### 3. RISC-V（`riscv64`）架构支持与构建指南

#### 3.1 兼容性评估结论
- **RISC-V 64 位 Linux（`riscv64gc-unknown-linux-gnu`）**：**✅ 原生支持**
  - **自研代码层**：全工作区 13 个 crate 均为纯安全 Rust（0 `unsafe`、0 内联汇编、0 `target_arch` 平台限制），所有二进制序列化（TsFile / WAL / PlanNode / Thrift / MTree）均采用显式大小端编码，天然适配 64 位小端 RISC-V 架构。
  - **核心依赖层**：`arrow 54`、`datafusion 46`、`tokio`、`redb`、`flate2(miniz_oxide)`、`lz4_flex`、`snap` 均为纯 Rust 可移植实现；仅有的 3 个 C/汇编底层依赖——`zstd-sys`（纯 C99）、`lzma-sys`（纯 C99）与 `psm 0.1.32`（内置 `riscv64.s` 栈切换支持）——均完整支持 `riscv64gc-unknown-linux-gnu`；且项目**无 `ring` / `openssl-sys` / `rocksdb-sys`** 等难移植本地依赖。
  - **零 JRE 运行优势**：边缘侧 RISC-V 设备无需部署 JVM 即可直接运行完整数据库（若需加载外部 Java UDF/Trigger JAR，可另行安装 OpenJDK 17+ RISC-V 版）。
- **RISC-V 32 位（`riscv32*`）**：**❌ 不支持**（`tokio` / `redb` / `arrow` 依赖 64 位地址空间与 64 位原子指令）。

#### 3.2 在 RISC-V 64 Linux 真机上原生构建
在已安装 Ubuntu / Debian / openEuler RISC-V 64 系统的主机或开发板上直接执行：
```bash
sudo apt-get update
sudo apt-get install -y build-essential pkg-config cmake git curl ca-certificates
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
source "$HOME/.cargo/env"

git clone https://github.com/liusw144/uu_iotdb.git
cd uu_iotdb
cargo build --manifest-path rust/Cargo.toml --release \
  -p iotdb-datanode -p iotdb-confignode -p iotdb-tools
```

#### 3.3 在 x86_64 Linux 主机上交叉编译到 `riscv64gc-unknown-linux-gnu`
```bash
# 1. 安装 RISC-V 交叉编译工具链与 Rust target
sudo apt-get update
sudo apt-get install -y gcc-riscv64-linux-gnu g++-riscv64-linux-gnu pkg-config cmake
rustup target add riscv64gc-unknown-linux-gnu

# 2. 指定链接器与 C 编译器交叉构建
export CARGO_TARGET_RISCV64GC_UNKNOWN_LINUX_GNU_LINKER=riscv64-linux-gnu-gcc
export CC_riscv64gc_unknown_linux_gnu=riscv64-linux-gnu-gcc
export AR_riscv64gc_unknown_linux_gnu=riscv64-linux-gnu-ar

cargo build --manifest-path rust/Cargo.toml --release \
  --target riscv64gc-unknown-linux-gnu \
  -p iotdb-datanode -p iotdb-confignode -p iotdb-tools

# 产物位于 rust/target/riscv64gc-unknown-linux-gnu/release/
```

---

### 4. Docker 容器化部署（Linux x86_64 / ARM64 / RISC-V 64）

```bash
# 构建多阶段精简镜像（零 JRE 依赖）
docker build -f rust/Dockerfile -t uu-iotdb:2.0.12 .

# 启动单机容器（持久化 data 目录并暴露全部服务端口）
docker run -d --name uu-iotdb \
  -p 6667:6667 \
  -p 18080:18080 \
  -p 1883:1883 \
  -p 9091:9091 \
  -v $(pwd)/iotdb-data:/iotdb/data \
  uu-iotdb:2.0.12
```

**默认端口一览：**

| 端口 | 服务 |
|------|------|
| `6667` | 客户端 Thrift RPC（兼容官方 IoTDB CLI / JDBC / Session） |
| `10710` | ConfigNode 内部管理 RPC |
| `10720` | ConfigNode Raft 共识通信 |
| `18080` | OpenAPI REST 服务（v1 / v2 / Table v1） |
| `1883` | 内嵌 MQTT 3.1.1 Broker |
| `9091` | Prometheus `/metrics` 监控端点 |

---

## 二、快速使用指南

### 1. 启动与停止服务

**Windows (PowerShell)：**
```powershell
.\rust\target\release\iotdb-datanode.exe `
  --data-dir .\data `
  --rpc-address 127.0.0.1:6667 `
  --config .\iotdb-core\node-commons\src\assembly\resources\conf\iotdb-system.properties `
  --metrics-address 127.0.0.1:9091
```

**Linux (Bash)：**
```bash
./rust/target/release/iotdb-datanode \
  --data-dir ./data \
  --rpc-address 0.0.0.0:6667 \
  --config ./iotdb-core/node-commons/src/assembly/resources/conf/iotdb-system.properties \
  --metrics-address 0.0.0.0:9091
```

> 默认超级用户：`root`，默认密码：`root`（支持通过 RBAC 接口修改密码、创建用户与角色）。按下 `Ctrl+C` 时服务会自动触发优雅停机并刷盘（`flush_all`）。

**启动 ConfigNode（集群模式）：**
```bash
# 节点 1（Seed ConfigNode）
./rust/target/release/iotdb-confignode --node-id 1 --data-dir ./cn1-data --internal-address 127.0.0.1:10710 --consensus-address 127.0.0.1:10720
```

---

### 2. 表模型（Table Model）使用示例

可使用官方 Apache IoTDB 2.0.12 CLI（`-sql_dialect table`）、JDBC 或 REST `/rest/table/v1/*` 连接：

```sql
-- 建库与切库
CREATE DATABASE factory;
USE factory;

-- 建表（支持 TAG / ATTRIBUTE / FIELD / TIME）
CREATE TABLE sensor_data (
    region STRING TAG,
    device_id STRING TAG,
    model STRING ATTRIBUTE,
    temperature DOUBLE FIELD,
    status BOOLEAN FIELD
);

-- 写入数据
INSERT INTO sensor_data(time, region, device_id, model, temperature, status)
VALUES
    (1700000000000, 'cn-north', 'd01', 'M100', 26.5, true),
    (1700000060000, 'cn-north', 'd01', 'M100', 27.2, true),
    (1700000120000, 'cn-east',  'd02', 'M200', 24.8, false);

-- 聚合与时间分桶查询
SELECT region, COUNT(temperature) AS cnt, AVG(temperature) AS avg_temp
FROM sensor_data
GROUP BY region
ORDER BY region;

-- 降采样 + 缺失值填充
SELECT date_bin(1m, time) AS bucket, AVG(temperature) AS temp
FROM sensor_data
GROUP BY date_bin(1m, time)
ORDER BY bucket
FILL METHOD LINEAR;
```

---

### 3. 树模型（Tree Model）使用示例

```sql
-- 创建数据库与时间序列（普通 & 对齐）
CREATE DATABASE root.plant;
CREATE TIMESERIES root.plant.d1.temp WITH DATATYPE=DOUBLE, ENCODING=GORILLA, COMPRESSOR=SNAPPY TAGS(city='beijing');
CREATE ALIGNED TIMESERIES root.plant.d2(temp DOUBLE, rpm INT64);

-- 写入数据（支持自动创建 Schema 与类型推断）
INSERT INTO root.plant.d1(time, temp) VALUES (1000, 36.5), (2000, 37.2), (3000, 38.0);
INSERT INTO root.plant.d2(time, temp, rpm) ALIGNED VALUES (1000, 40.0, 1200), (2000, 41.5, 1250);

-- 通配展开与 ALIGN BY DEVICE
SELECT temp FROM root.plant.* WHERE time >= 1000 ALIGN BY DEVICE;

-- 降采样与填充
SELECT avg(temp) FROM root.plant.d1 GROUP BY ([1000, 4000), 1000ms) FILL(PREVIOUS);

-- 事件窗口（SESSION / VARIATION / CONDITION / COUNT）
SELECT count(temp) FROM root.plant.d1 GROUP BY SESSION(500ms);

-- 最新点查询（带 TreeLastCache 加速）
SELECT LAST temp FROM root.plant.*;

-- 查询结果写回
SELECT temp INTO root.plant.summary(d1_temp) FROM root.plant.d1;
```

---

### 4. REST API 使用示例（OpenAPI v1 / v2 / Table v1）

```bash
# 健康检查（无需认证）
curl http://127.0.0.1:18080/ping

# 树模型 v2 写入与查询（HTTP Basic Auth: root:root）
curl -u root:root -X POST http://127.0.0.1:18080/rest/v2/nonQuery \
  -H "Content-Type: application/json" \
  -d '{"sql":"CREATE DATABASE root.demo"}'

curl -u root:root -X POST http://127.0.0.1:18080/rest/v2/insertTablet \
  -H "Content-Type: application/json" \
  -d '{"device":"root.demo.d1","timestamps":[1000,2000],"measurements":["s1"],"data_types":["DOUBLE"],"values":[[21.5,22.8]],"is_aligned":false}'

curl -u root:root -X POST http://127.0.0.1:18080/rest/v2/query \
  -H "Content-Type: application/json" \
  -d '{"sql":"SELECT s1 FROM root.demo.d1"}'

# 表模型 Table v1 查询
curl -u root:root -X POST http://127.0.0.1:18080/rest/table/v1/query \
  -H "Content-Type: application/json" \
  -d '{"database":"factory","sql":"SELECT * FROM sensor_data LIMIT 10"}'
```

---

### 5. MQTT 3.1.1 接入示例

```bash
mosquitto_pub -h 127.0.0.1 -p 1883 -u root -P root -q 1 \
  -t "root.mqtt.d1" \
  -m '{"device":"root.mqtt.d1","timestamp":1700000000000,"measurements":["temp","ok"],"values":[28.5,true]}'
```

---

### 6. 运维诊断与升级迁移工具（`iotdb-tools`）

```bash
# 查看版本信息
iotdb-tools info

# 导出 TsFile / WAL / DataRegion 为标准 JSON
iotdb-tools tsfile-dump --in ./data/100-0-0-0.tsfile
iotdb-tools wal-dump --in ./wal/0.wal
iotdb-tools storage-dump --data-dir ./data --db root.plant

# 原地升级预检（只读扫描 Java IoTDB 2.0.12 数据目录）
iotdb-tools upgrade-check --data-dir /path/to/java-iotdb/data

# 升级前元数据备份 & 异常一键回退
iotdb-tools backup-metadata   --data-dir ./data --backup-dir ./meta-backup
iotdb-tools rollback-metadata --backup-dir ./meta-backup --data-dir ./data

# 在线迁移双端零差异核对
iotdb-tools cluster-verify --source-dir /path/to/java/data --target-dir /path/to/rust/data --db root.plant
```

---

### 7. 开发校验与测试

**Windows：**
```powershell
powershell -ExecutionPolicy Bypass -File rust/scripts/check.ps1
```

**Linux：**
```bash
cd rust
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

---

## 三、生产级运维、可观测性与性能基准

### 1. 生产部署模板（Docker Compose / Prometheus / Grafana / systemd）

`rust/deploy/` 目录已提供开箱即用的生产部署与监控编排：

- **Docker Compose + Prometheus 一键拉起**：
  ```bash
  cd rust/deploy
  docker compose up -d
  ```
- **Kubernetes 健康探针与 Prometheus 指标**（默认 `--metrics-port 9091`）：
  - `GET /healthz`：存活探针（`200 OK`）
  - `GET /readyz`：就绪探针（正常 `200 OK`，磁盘低水位或只读模式下自动返回 `503 Service Unavailable`）
  - `GET /metrics`：暴露 RPC 吞吐、活跃连接、内存水位/峰值/OOM 拒绝、磁盘剩余空间、只读状态与安全审计指标
- **Grafana 看板与告警规则**：直接导入 [rust/deploy/grafana-dashboard.json](rust/deploy/grafana-dashboard.json)，配合 [rust/deploy/alerts.yml](rust/deploy/alerts.yml) 即可启用宕机、只读保护、OOM 拒绝与认证暴破告警。
- **Linux systemd 服务**：复制 [rust/deploy/uu-iotdb.service](rust/deploy/uu-iotdb.service) 至 `/etc/systemd/system/` 并启用 `systemctl enable --now uu-iotdb`。
- **在线运维 SQL（需 `root` / `Maintain` 权限，自动记入 `audit.log`）**：
  ```sql
  SET SYSTEM TO READONLY;   -- 手动切换只读保护（拦截写入，返回 600）
  SET SYSTEM TO RUNNING;    -- 恢复可写
  FLUSH;                    -- 主动刷盘 MemTable -> TsFile 并原子快照 MTree
  ```

### 2. 端到端性能压测实测（Release 模式）

使用内置压测示例一键复现：
```bash
cargo run --release --manifest-path rust/Cargo.toml --example bench_e2e -p iotdb-datanode
```

单机实测结果（Windows x64，`--release`）：

| 压测项 | 规模与配置 | 实测耗时 | 吞吐 / 压缩率 |
|--------|-----------|---------|--------------|
| **TsFile 对齐写入** | 400,000 点（100k 行 × 4 列，LZ4 + Gorilla/TS_2DIFF） | `31.10 ms` | **12.86M pts/s**（`36.76 KiB`，`0.09 B/pt`） |
| **TsFile 单列读取** | 100,000 点全量解码扫描 | `11.45 ms` | **8.73M pts/s** |
| **Tree SQL 单行写入** | 2,000 条 `INSERT`（含 WAL + RBAC + MTree） | `513.55 ms` | **3,894 stmts/s** |
| **Tree SQL 查询** | 2,000 行 `SELECT` | `1.10 ms` | 毫秒级响应 |
| **在线 `FLUSH`** | MemTable → TsFile + `MTree` `fsync` 原子快照 | `7.46 ms` | 毫秒级持久化 |

---

## 四、目录结构与更多文档

```text
uu_iotdb/
├── README.md                          # 本文档（安装与使用指南）
├── .github/workflows/rust-ci.yml      # Windows & Linux 双平台 CI 流水线
├── iotdb-protocol/                    # 官方 IoTDB 2.0.12 Thrift IDL（构建 iotdb-thrift 依赖）
└── rust/
    ├── Cargo.toml                     # 13-crate Workspace 清单
    ├── Dockerfile                     # 多阶段零 JRE Linux 镜像
    ├── crates/
    │   ├── tsfile/                    # TsFile 2.5.0 读写与编解码
    │   ├── iotdb-common/              # 状态码、路径、配置、时间分区
    │   ├── iotdb-plan-serde/          # 写路径 PlanNode 序列化
    │   ├── iotdb-wal/                 # WAL 帧编解码与恢复
    │   ├── iotdb-storage/             # DataRegion / MemTable / Mods / Compaction
    │   ├── iotdb-schema/              # 树模型 MTree / TagManager / Schema Template
    │   ├── iotdb-consensus/           # Simple / Raft / IoTConsensus
    │   ├── iotdb-confignode/          # 集群控制面 / 分区 / 均衡 / Procedure
    │   ├── iotdb-thrift/              # Thrift RPC 协议桩
    │   ├── iotdb-sql/                 # 表模型 & 树模型 SQL 解析器
    │   ├── iotdb-query/               # DataFusion 表模型引擎 + 树模型查询算子
    │   ├── iotdb-plugin-host/         # JVM 懒探测 / Arrow IPC 桥接 / UDF / Trigger / Pipe / Subscription / AINode
    │   ├── iotdb-datanode/            # DataNode 服务（RPC / REST / MQTT / RBAC / LOAD）
    │   └── iotdb-tools/               # 诊断 / 升级预检 / 回退 / 迁移核对 CLI
    ├── docs/                          # 架构手册、兼容性矩阵、迁移手册、插件开发指南
    └── scripts/                       # 构建、校验、打包、在线迁移与上游同步脚本
```

更多详细文档请参阅：
- 架构与运维手册：[rust/docs/README.md](rust/docs/README.md)
- 兼容性矩阵：[rust/docs/compatibility-matrix.md](rust/docs/compatibility-matrix.md)
- 在线迁移与回退手册：[rust/docs/migration-runbook.md](rust/docs/migration-runbook.md)
- 插件与扩展开发指南：[rust/docs/plugin-dev-guide.md](rust/docs/plugin-dev-guide.md)

## 开源协议与版权声明

本项目遵循 [Apache License 2.0](LICENSE)，上游归属与专利声明详见 [NOTICE](NOTICE)。
