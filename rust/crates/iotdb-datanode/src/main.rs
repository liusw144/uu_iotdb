// Ported from: iotdb-core/datanode/src/main/java/org/apache/iotdb/db/service/DataNode.java
//! Standalone Apache IoTDB 2.0.12 Rust DataNode server binary.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use clap::Parser;
use iotdb_common::{
    default_advertise_host, format_host_port, strip_ipv6_brackets, IoTDBConfig, Properties,
};
use iotdb_datanode::{
    build_hot_reload_tls_acceptor, detect_cgroup_memory_limit,
    resolve_effective_memory_budget_bytes, spawn_datanode_cluster_loop, ClientRpcServer,
    ClusterPartitionCache, ClusterRuntime, DataNodeInternalRpcServer, DataRegionConsensusManager,
    LdapAuthConfig, LdapAuthProvider, MetricsRegistry, MqttBrokerServer, RestServer,
    TlsServerConfig,
};
use tokio::net::TcpListener;
use tracing::{info, warn};

#[derive(Debug, Parser)]
#[command(
    name = "iotdb-datanode",
    version,
    about = "Apache IoTDB 2.0.12 Rust DataNode"
)]
struct Args {
    /// Path to `iotdb-system.properties` configuration file
    #[arg(long)]
    config: Option<PathBuf>,
    /// Host address to bind RPC server (overrides config)
    #[arg(long)]
    host: Option<String>,
    /// Port to bind client RPC service (default 6667, overrides config)
    #[arg(long)]
    port: Option<u16>,
    /// Data directory for persistent metadata & storage (overrides config)
    #[arg(long)]
    data_dir: Option<PathBuf>,
    /// Prometheus metrics port (0 disables metrics HTTP server)
    #[arg(long, default_value_t = 0)]
    metrics_port: u16,
    /// OpenAPI REST service port (0 disables REST HTTP server; standard port: 18080)
    #[arg(long, default_value_t = 0)]
    rest_port: u16,
    /// Embedded MQTT 3.1.1 broker port (0 disables MQTT server; standard port: 1883)
    #[arg(long, default_value_t = 0)]
    mqtt_port: u16,
    /// Background MemTable flush interval in seconds (0 disables periodic flusher)
    #[arg(long, default_value_t = 30)]
    flush_interval_secs: u64,
    /// Global MemoryManager OOM ceiling in MiB (default 2048 MiB, auto-capped to 75% of Linux cgroup limit when unset)
    #[arg(long)]
    memory_budget_mb: Option<u64>,
    /// Maximum concurrent Thrift TCP client connections (default 1024)
    #[arg(long, default_value_t = 1024)]
    max_connections: usize,
    /// Idle TCP connection timeout in seconds (default 300s)
    #[arg(long, default_value_t = 300)]
    idle_timeout_secs: u64,
    /// Minimum free disk space in MiB before engaging auto read-only protection (0 disables)
    #[arg(long, default_value_t = 512)]
    disk_min_free_mb: u64,
    /// Background Compaction & TTL purge interval in seconds (0 disables)
    #[arg(long, default_value_t = 60)]
    compaction_interval_secs: u64,
    /// Slow query warning threshold in milliseconds (default 5000ms)
    #[arg(long, default_value_t = 5000)]
    slow_query_ms: u64,
    /// MemTable auto-flush backpressure threshold in MiB (default 256 MiB, auto-scaled in small containers; 0 disables)
    #[arg(long)]
    memtable_flush_mb: Option<u64>,
    /// DataNode internal RPC port for cross-node forwarding & cache sync (0 disables; standard: 10730)
    #[arg(long, default_value_t = 0)]
    internal_port: u16,
    /// DataRegion durable IoTConsensus replication port (0 disables; standard in cluster mode: 10760)
    #[arg(long, default_value_t = 0)]
    data_consensus_port: u16,
    /// Optional seed ConfigNode addresses (e.g. `confignode-1:10710,confignode-2:10710`) for cluster mode
    #[arg(long)]
    seed_config_node: Option<String>,
    /// Optional explicit DataNode ID in cluster mode (0 = auto-assign and persist in data_dir)
    #[arg(long, default_value_t = 0)]
    node_id: i32,
    /// Reachable hostname/IP advertised to ConfigNode and peer DataNodes in cluster mode
    #[arg(long)]
    advertise_host: Option<String>,
    /// Data replication factor for DataRegions in cluster mode (default 2)
    #[arg(long, default_value_t = 2)]
    data_replication_factor: usize,
    /// Path to PEM server certificate chain to enable TLS on Thrift / REST / MQTT
    #[arg(long)]
    tls_cert: Option<PathBuf>,
    /// Path to PEM server private key (required when `--tls-cert` is set)
    #[arg(long)]
    tls_key: Option<PathBuf>,
    /// Optional path to PEM client CA bundle to enforce mutual TLS (mTLS)
    #[arg(long)]
    tls_client_ca: Option<PathBuf>,
    /// Optional explicit standalone AINode Thrift RPC endpoint (e.g. `127.0.0.1:10810`)
    #[arg(long)]
    ainode_endpoint: Option<String>,
    /// Optional LDAP v3 server hostname/IP to enable external LDAP Simple Bind authentication
    #[arg(long)]
    ldap_host: Option<String>,
    /// LDAP v3 server TCP port (default 389)
    #[arg(long, default_value_t = 389)]
    ldap_port: u16,
    /// LDAP Distinguished Name bind template containing `{username}` (e.g. `uid={username},ou=users,dc=example,dc=com`)
    #[arg(long)]
    ldap_bind_dn: Option<String>,
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut sigterm) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = sigterm.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_ansi(!cfg!(windows))
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let mut cfg_host = "127.0.0.1".to_string();
    let mut cfg_port: u16 = 6667;
    let mut cfg_ldap_host: Option<String> = None;
    let mut cfg_ldap_port: Option<u16> = None;
    let mut cfg_ldap_bind_dn: Option<String> = None;
    if let Some(ref cfg_path) = args.config {
        let props = Properties::from_file(cfg_path)?;
        let _cfg = IoTDBConfig::from_properties(&props)?;
        info!("Loaded configuration from {}", cfg_path.display());
        if let Some(h) = props.get("dn_rpc_address") {
            cfg_host = h.to_string();
        }
        if let Some(p) = props.get("dn_rpc_port").and_then(|s| s.parse::<u16>().ok()) {
            cfg_port = p;
        }
        if let Some(lh) = props.get("ldap_host").filter(|s| !s.trim().is_empty()) {
            cfg_ldap_host = Some(lh.trim().to_string());
        }
        if let Some(lp) = props.get("ldap_port").and_then(|s| s.parse::<u16>().ok()) {
            cfg_ldap_port = Some(lp);
        }
        if let Some(dn) = props.get("ldap_bind_dn").filter(|s| !s.trim().is_empty()) {
            cfg_ldap_bind_dn = Some(dn.trim().to_string());
        }
    }

    let host = args.host.unwrap_or(cfg_host);
    let port = args.port.unwrap_or(cfg_port);
    let data_dir = args.data_dir.unwrap_or_else(|| PathBuf::from("data"));

    let addr = format_host_port(&host, port);
    let listener = TcpListener::bind(&addr).await?;
    let detected_cgroup = detect_cgroup_memory_limit();
    let (mem_bytes, capped_by_cgroup) =
        resolve_effective_memory_budget_bytes(args.memory_budget_mb, detected_cgroup);
    if capped_by_cgroup {
        info!(
            cgroup_mib = detected_cgroup.unwrap_or(0) / (1024 * 1024),
            effective_budget_mib = mem_bytes / (1024 * 1024),
            "Detected Linux cgroup memory limit; auto-capped MemoryManager budget to 75%"
        );
    }
    let disk_min_bytes = args.disk_min_free_mb.saturating_mul(1024 * 1024);
    let server = Arc::new(ClientRpcServer::open_with_limits(
        &data_dir,
        mem_bytes,
        args.max_connections,
        Duration::from_secs(args.idle_timeout_secs.max(1)),
        disk_min_bytes,
    )?);
    server
        .query_manager
        .set_slow_query_threshold(Duration::from_millis(args.slow_query_ms));
    let memtable_flush_bytes = match args.memtable_flush_mb {
        Some(mb) => mb.saturating_mul(1024 * 1024),
        None => {
            let default_flush = 256 * 1024 * 1024;
            if capped_by_cgroup {
                default_flush.min((mem_bytes / 4).max(8 * 1024 * 1024))
            } else {
                default_flush
            }
        }
    };
    server
        .storage
        .set_memtable_flush_threshold(memtable_flush_bytes);
    server.set_config_path(args.config.clone());
    if let Some(ref ep) = args.ainode_endpoint {
        server.set_ainode_endpoint(Some(ep.clone()));
        info!("Configured standalone AINode endpoint: {ep}");
    }
    if let Some(ldap_host) = args.ldap_host.clone().or(cfg_ldap_host) {
        let ldap_port = if args.ldap_host.is_some() {
            args.ldap_port
        } else {
            cfg_ldap_port.unwrap_or(args.ldap_port)
        };
        let bind_dn_template = args
            .ldap_bind_dn
            .clone()
            .or(cfg_ldap_bind_dn)
            .unwrap_or_else(|| "uid={username},ou=users,dc=iotdb,dc=local".to_string());
        server
            .auth
            .set_external_auth(Some(Arc::new(LdapAuthProvider::new(LdapAuthConfig {
                host: ldap_host.clone(),
                port: ldap_port,
                bind_dn_template,
                timeout_ms: 5_000,
            }))));
        info!("Configured external LDAP v3 authenticator ({ldap_host}:{ldap_port})");
    }
    let (tls_acceptor, tls_resolver) = match (&args.tls_cert, &args.tls_key) {
        (Some(cert_path), Some(key_path)) => {
            let (acc, resolver) = build_hot_reload_tls_acceptor(
                &TlsServerConfig {
                    cert_path: cert_path.clone(),
                    key_path: key_path.clone(),
                    client_ca_path: args.tls_client_ca.clone(),
                },
                Duration::from_secs(5),
            )?;
            if args.tls_client_ca.is_some() {
                info!(
                    "Pure-Rust hot-reloading mutual TLS (mTLS) enabled for Thrift RPC, REST, and MQTT"
                );
            } else {
                info!("Pure-Rust hot-reloading TLS enabled for Thrift RPC, REST, and MQTT");
            }
            (Some(acc), Some(resolver))
        }
        (Some(_), None) | (None, Some(_)) => {
            anyhow::bail!("both --tls-cert and --tls-key must be specified together");
        }
        (None, None) => (None, None),
    };

    let (tx, rx) = tokio::sync::watch::channel(false);
    if let Some(resolver) = tls_resolver {
        resolver.spawn_watch_loop(rx.clone());
    }

    if args.disk_min_free_mb > 0 {
        Arc::clone(&server.disk_monitor).spawn_background_monitor(
            Arc::clone(&server.storage),
            Duration::from_secs(30),
            rx.clone(),
        );
    }

    if args.metrics_port > 0 {
        let m_addr = format_host_port(&host, args.metrics_port);
        let m_listener = TcpListener::bind(&m_addr).await?;
        let metrics = Arc::new(MetricsRegistry::from_server(Arc::clone(&server)));
        let m_rx = rx.clone();
        tokio::spawn(async move {
            let _ = metrics.serve(m_listener, m_rx).await;
        });
    }

    if args.rest_port > 0 {
        let r_addr = format_host_port(&host, args.rest_port);
        let r_listener = TcpListener::bind(&r_addr).await?;
        let rest = Arc::new(RestServer::new(Arc::clone(&server)));
        let r_rx = rx.clone();
        let r_tls = tls_acceptor.clone();
        let scheme = if r_tls.is_some() { "https" } else { "http" };
        info!("OpenAPI REST service listening on {scheme}://{r_addr}");
        tokio::spawn(async move {
            let _ = rest.serve_with_tls(r_listener, r_tls, r_rx).await;
        });
    }

    if args.mqtt_port > 0 {
        let q_addr = format_host_port(&host, args.mqtt_port);
        let q_listener = TcpListener::bind(&q_addr).await?;
        let mqtt = Arc::new(MqttBrokerServer::new(Arc::clone(&server)));
        let q_rx = rx.clone();
        let q_tls = tls_acceptor.clone();
        let scheme = if q_tls.is_some() { "mqtts" } else { "mqtt" };
        info!("Embedded MQTT 3.1.1 broker listening on {scheme}://{q_addr}");
        tokio::spawn(async move {
            let _ = mqtt.serve_with_tls(q_listener, q_tls, q_rx).await;
        });
    }

    let partition_cache = Arc::new(ClusterPartitionCache::new());
    let effective_internal_port = if args.internal_port > 0 {
        args.internal_port
    } else if args.seed_config_node.is_some() {
        10730
    } else {
        0
    };
    let effective_data_consensus_port = if args.data_consensus_port > 0 {
        args.data_consensus_port
    } else if args.seed_config_node.is_some() {
        10760
    } else {
        0
    };

    let internal_srv = if effective_internal_port > 0 {
        let i_addr = format_host_port(&host, effective_internal_port);
        let i_listener = TcpListener::bind(&i_addr).await?;
        let srv = Arc::new(DataNodeInternalRpcServer::new(
            Arc::clone(&server),
            Arc::clone(&partition_cache),
        ));
        let i_rx = rx.clone();
        info!("DataNode internal RPC service listening on {i_addr}");
        let srv_serve = Arc::clone(&srv);
        tokio::spawn(async move {
            let _ = srv_serve.serve(i_listener, i_rx).await;
        });
        Some(srv)
    } else {
        None
    };

    if let Some(ref seed) = args.seed_config_node {
        let seeds: Vec<String> = seed
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        if !seeds.is_empty() {
            let advertise = args
                .advertise_host
                .as_deref()
                .map(|h| strip_ipv6_brackets(h).to_string())
                .unwrap_or_else(|| default_advertise_host(&host));
            let runtime = Arc::new(
                ClusterRuntime::new(
                    args.node_id,
                    seeds.clone(),
                    advertise.clone(),
                    port,
                    effective_internal_port,
                    args.data_replication_factor,
                    data_dir.clone(),
                    Arc::clone(&partition_cache),
                )
                .with_data_consensus_port(effective_data_consensus_port),
            );
            if effective_data_consensus_port > 0 {
                let c_addr = format_host_port(&host, effective_data_consensus_port);
                let c_listener = TcpListener::bind(&c_addr).await?;
                let consensus_mgr = DataRegionConsensusManager::new(
                    runtime.node_id(),
                    data_dir.clone(),
                    Arc::clone(&server),
                    Arc::clone(&partition_cache),
                );
                runtime.attach_consensus(Arc::clone(&consensus_mgr));
                if let Some(ref isrv) = internal_srv {
                    isrv.attach_consensus(Arc::clone(&consensus_mgr));
                }
                let iot_srv = consensus_mgr.iot_server();
                let c_rx = rx.clone();
                info!("DataRegion IoTConsensus service listening on {c_addr}");
                tokio::spawn(async move {
                    let _ = iot_srv.serve(c_listener, c_rx).await;
                });
            }
            *server.cluster.write() = Some(Arc::clone(&runtime));
            info!(
                "Cluster mode enabled with seed ConfigNodes {seeds:?} (advertise={advertise}, internal_port={effective_internal_port}, data_consensus_port={effective_data_consensus_port}, rf={})",
                args.data_replication_factor
            );
            spawn_datanode_cluster_loop(runtime, rx.clone());
        }
    }

    if args.flush_interval_secs > 0 {
        Arc::clone(&server.storage)
            .spawn_background_flusher(Duration::from_secs(args.flush_interval_secs), rx.clone());
    }

    if args.compaction_interval_secs > 0 {
        Arc::clone(&server.storage).spawn_background_maintenance(
            Duration::from_secs(args.compaction_interval_secs),
            4,
            rx.clone(),
        );
    }

    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        let _ = tx.send(true);
    });

    let res = Arc::clone(&server)
        .serve_with_tls(listener, tls_acceptor, rx)
        .await;
    // Graceful shutdown: stop background CQ/Pipe writers BEFORE flushing active MemTables and checkpointing MTree.
    server.cq_runtime.shutdown_all();
    server.pipe_runtime.shutdown_all();
    if let Err(e) = server.storage.flush_all() {
        warn!("Error flushing StorageEngine on shutdown: {e}");
    }
    if let Err(e) = server.tree_schema.snapshot() {
        warn!("Error snapshotting Tree SchemaRegion on shutdown: {e}");
    }
    res
}
