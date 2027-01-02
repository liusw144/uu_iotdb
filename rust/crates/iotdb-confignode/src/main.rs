// Ported from: iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/service/ConfigNode.java
//! Apache IoTDB 2.0.12 Rust ConfigNode server binary (real TCP Raft + cluster control RPC).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use clap::Parser;
use iotdb_common::security::cluster_transport::{ClusterSecurityConfig, ClusterTlsFiles};
use iotdb_common::{
    default_advertise_host, format_host_port, parse_host_port, strip_ipv6_brackets,
};
use iotdb_confignode::{
    spawn_confignode_background_tasks, ConfigControlServer, ConfigNodeLocation,
    ConfigNodeStateMachine, NodeManager, NoopDataNodeSyncHook, PartitionManager, ProcedureExecutor,
    DEFAULT_SERIES_PARTITION_SLOT_NUM,
};
use iotdb_consensus::{ConsensusGroupId, RaftNode, StateMachine, TcpRaftServer, TcpRaftTransport};
use tokio::net::TcpListener;
use tracing::info;

#[derive(Debug, Parser)]
#[command(
    name = "iotdb-confignode",
    version,
    about = "Apache IoTDB 2.0.12 Rust ConfigNode"
)]
struct Args {
    #[arg(long, default_value_t = 1)]
    node_id: i32,
    #[arg(long, default_value = "127.0.0.1")]
    host: String,
    /// Reachable address advertised to peers and DataNodes (defaults to `--host`, or `127.0.0.1` when `--host=0.0.0.0`)
    #[arg(long)]
    advertise_host: Option<String>,
    #[arg(long, default_value_t = 10720)]
    consensus_port: u16,
    /// Control-plane TCP RPC port for DataNode registration, heartbeats, and partition queries
    #[arg(long, default_value_t = 10710)]
    control_port: u16,
    #[arg(long, default_value = "confignode_data")]
    data_dir: PathBuf,
    /// Optional cluster peers in `id=host:port,id=host:port` format for 3-node TCP Raft
    #[arg(long)]
    peers: Option<String>,
    /// Optional control-plane endpoints in `id=host:port,...` format (defaults to peer hosts on `--control-port`)
    #[arg(long)]
    control_peers: Option<String>,
    /// DataNode heartbeat liveness timeout in milliseconds
    #[arg(long, default_value_t = 5000)]
    heartbeat_timeout_ms: i64,
    /// Shared secret token authenticating internal cluster Control (10710) and Raft (10720) ports; also reads `IOTDB_CLUSTER_TOKEN` env var
    #[arg(long)]
    cluster_token: Option<String>,
    /// PEM certificate chain for internal cluster TLS/mTLS
    #[arg(long)]
    cluster_tls_cert: Option<PathBuf>,
    /// PEM private key for internal cluster TLS/mTLS
    #[arg(long)]
    cluster_tls_key: Option<PathBuf>,
    /// PEM CA bundle for internal cluster TLS/mTLS peer verification
    #[arg(long)]
    cluster_tls_ca: Option<PathBuf>,
    /// Optional SNI server name override for outbound cluster TLS connections
    #[arg(long)]
    cluster_tls_server_name: Option<String>,
    /// Maximum concurrent inbound TCP connections per internal listener
    #[arg(long, default_value_t = 1024)]
    max_connections: usize,
}

fn parse_peer_map(raw: Option<&str>) -> BTreeMap<i32, String> {
    let mut map = BTreeMap::new();
    if let Some(s) = raw {
        for item in s.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            if let Some((id_str, addr_str)) = item.split_once('=') {
                if let Ok(peer_id) = id_str.trim().parse::<i32>() {
                    map.insert(peer_id, addr_str.trim().to_string());
                }
            }
        }
    }
    map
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
    let advertise_host = args
        .advertise_host
        .as_deref()
        .map(|h| strip_ipv6_brackets(h).to_string())
        .unwrap_or_else(|| default_advertise_host(&args.host));

    let raft_peers = parse_peer_map(args.peers.as_deref());
    let mut control_peers = parse_peer_map(args.control_peers.as_deref());

    let cluster_tls = match (
        &args.cluster_tls_cert,
        &args.cluster_tls_key,
        &args.cluster_tls_ca,
    ) {
        (Some(cert), Some(key), Some(ca)) => Some(ClusterTlsFiles {
            cert_path: cert.clone(),
            key_path: key.clone(),
            ca_path: ca.clone(),
            server_name: args.cluster_tls_server_name.clone(),
            require_client_auth: true,
        }),
        (None, None, None) => None,
        _ => {
            anyhow::bail!(
                "--cluster-tls-cert, --cluster-tls-key, and --cluster-tls-ca must all be specified together"
            );
        }
    };
    let cluster_sec = Arc::new(ClusterSecurityConfig::build(
        args.cluster_token
            .clone()
            .or_else(|| std::env::var("IOTDB_CLUSTER_TOKEN").ok()),
        cluster_tls.as_ref(),
        args.max_connections,
    )?);

    let mut members: BTreeSet<i32> = [args.node_id].into_iter().collect();
    let transport = Arc::new(
        TcpRaftTransport::new(Duration::from_millis(900)).with_security(Arc::clone(&cluster_sec)),
    );

    for (&peer_id, addr_str) in &raft_peers {
        members.insert(peer_id);
        if peer_id != args.node_id {
            transport.register_peer_endpoint(peer_id, addr_str.clone());
        }
        control_peers.entry(peer_id).or_insert_with(|| {
            let host_only = parse_host_port(addr_str)
                .map(|(h, _)| h)
                .unwrap_or_else(|_| strip_ipv6_brackets(addr_str).to_string());
            format_host_port(&host_only, args.control_port)
        });
    }
    control_peers
        .entry(args.node_id)
        .or_insert_with(|| format_host_port(&advertise_host, args.control_port));

    let configured_cns: Vec<ConfigNodeLocation> = members
        .iter()
        .map(|&id| {
            let ctrl_addr = control_peers
                .get(&id)
                .cloned()
                .unwrap_or_else(|| format_host_port(&advertise_host, args.control_port));
            let (internal_ip, internal_port) = parse_host_port(&ctrl_addr)
                .unwrap_or_else(|_| (advertise_host.clone(), args.control_port));
            let cons_port = raft_peers
                .get(&id)
                .and_then(|a| parse_host_port(a).ok().map(|(_, p)| p))
                .unwrap_or(args.consensus_port);
            ConfigNodeLocation {
                node_id: id,
                internal_ip,
                internal_port,
                consensus_port: cons_port,
            }
        })
        .collect();

    let sm = Arc::new(ConfigNodeStateMachine::default());
    let raft = Arc::new(RaftNode::open(
        args.node_id,
        ConsensusGroupId::config_region(0),
        &args.data_dir,
        members.clone(),
        Arc::clone(&sm) as Arc<dyn StateMachine>,
        Arc::clone(&transport) as _,
    )?);

    let nm = Arc::new(NodeManager::new(
        Arc::clone(&raft),
        Arc::clone(&sm),
        args.heartbeat_timeout_ms.max(1000),
    ));
    let pm = Arc::new(PartitionManager::new(
        Arc::clone(&raft),
        Arc::clone(&sm),
        DEFAULT_SERIES_PARTITION_SLOT_NUM,
        604_800_000,
    ));

    let control_srv = Arc::new(ConfigControlServer::new(
        args.node_id,
        Arc::clone(&raft),
        Arc::clone(&sm),
        Arc::clone(&nm),
        Arc::clone(&pm),
        control_peers,
    ));
    control_srv.set_security(Arc::clone(&cluster_sec));
    let proc_exec = Arc::new(ProcedureExecutor::open(
        args.data_dir.join("cn_proc.redb"),
        Arc::clone(&raft),
        Arc::clone(&sm),
        Arc::clone(&pm),
        Arc::new(NoopDataNodeSyncHook),
    )?);
    control_srv.attach_procedure_executor(proc_exec);

    let raft_addr = format_host_port(&args.host, args.consensus_port);
    let raft_listener = TcpListener::bind(&raft_addr).await?;
    let ctrl_addr = format_host_port(&args.host, args.control_port);
    let ctrl_listener = TcpListener::bind(&ctrl_addr).await?;

    info!(
        "Rust IoTDB ConfigNode (id={}, members={:?}, advertise={}) Raft listening on {raft_addr}, Control RPC on {ctrl_addr}",
        args.node_id, members, advertise_host
    );

    // For single-node clusters, immediately campaign to become Leader.
    if members.len() == 1 {
        let _ = raft.campaign();
    }

    let (tx, rx) = tokio::sync::watch::channel(false);
    let ctrl_srv_task = Arc::clone(&control_srv);
    let ctrl_rx = rx.clone();
    tokio::spawn(async move {
        let _ = ctrl_srv_task.serve(ctrl_listener, ctrl_rx).await;
    });

    spawn_confignode_background_tasks(
        Arc::clone(&control_srv),
        configured_cns,
        Duration::from_millis(250),
        Duration::from_millis(1000),
        Duration::from_millis(1800),
        rx.clone(),
    );

    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        let _ = tx.send(true);
    });
    TcpRaftServer::serve_with_security(raft_listener, raft, cluster_sec, rx).await?;
    Ok(())
}
