# UU-IoTDB Monitoring & Alerting (Prometheus + Grafana)

This directory contains production-ready observability assets for **UU-IoTDB** (`iotdb-datanode`, default metrics port `:9091`):

- `uu-iotdb-dashboard.json`: Grafana v10+ dashboard covering node health, read-only disk protection, RPC throughput, MemoryManager / MemTable watermarks, Compaction / Auto-Flush / TTL purges, slow queries, and RBAC auth failures.
- `prometheus-alerts.yml`: Prometheus alerting rules (`UuIoTDBNodeDown`, `UuIoTDBReadOnlyMode`, `UuIoTDBLowDiskSpace`, `UuIoTDBHighMemoryUsage`, `UuIoTDBMemoryRejections`, `UuIoTDBSlowQuerySpike`, `UuIoTDBAuthFailureSpike`).

## Quick Setup

1. **Prometheus scrape config** (`prometheus.yml`):
   ```yaml
   rule_files:
     - "prometheus-alerts.yml"

   scrape_configs:
     - job_name: "uu-iotdb"
       scrape_interval: 15s
       static_configs:
         - targets: ["127.0.0.1:9091"]
   ```

2. **Grafana import**:
   - Open Grafana -> **Dashboards** -> **New** -> **Import** -> upload `uu-iotdb-dashboard.json` and select your Prometheus data source.
