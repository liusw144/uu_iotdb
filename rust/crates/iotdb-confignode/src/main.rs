// Ported from: iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/service/ConfigNode.java
//! Apache IoTDB 2.0.12 Rust ConfigNode server binary (real TCP Raft).

use std::collections::BTreeSet;
use std::net::ToSocketAddrs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use clap::Parser;
use iotdb_confignode::ConfigNodeStateMachine;
use iotdb_consensus::{ConsensusGroupId, RaftNode, StateMachine, TcpRaftServer, TcpRaftTransport};
use tokio::net::TcpListener;
use tracing::{info, warn};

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
    #[arg(long, default_value_t = 10720)]
    consensus_port: u16,
    #[arg(long, default_value = "confignode_data")]
    data_dir: PathBuf,
    /// Optional cluster peers in `id=host:port,id=host:port` format for 3-node TCP Raft
    #[arg(long)]
    peers: Option<String>,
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
    let mut members: BTreeSet<i32> = [args.node_id].into_iter().collect();
    let transport = Arc::new(TcpRaftTransport::new(Duration::from_secs(3)));

    if let Some(ref peers_arg) = args.peers {
        for item in peers_arg
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if let Some((id_str, addr_str)) = item.split_once('=') {
                if let Ok(peer_id) = id_str.trim().parse::<i32>() {
                    members.insert(peer_id);
                    if peer_id != args.node_id {
                        match addr_str
                            .trim()
                            .to_socket_addrs()
                            .ok()
                            .and_then(|mut it| it.next())
                        {
                            Some(sock) => transport.register_peer(peer_id, sock),
                            None => warn!("Could not resolve Raft peer {peer_id}={addr_str} yet"),
                        }
                    }
                }
            }
        }
    }

    let sm = Arc::new(ConfigNodeStateMachine::default());
    let raft = Arc::new(RaftNode::open(
        args.node_id,
        ConsensusGroupId::config_region(0),
        &args.data_dir,
        members.clone(),
        Arc::clone(&sm) as Arc<dyn StateMachine>,
        Arc::clone(&transport) as _,
    )?);

    let addr = format!("{}:{}", args.host, args.consensus_port);
    let listener = TcpListener::bind(&addr).await?;
    info!(
        "Rust IoTDB ConfigNode (id={}, members={:?}) listening on {addr}",
        args.node_id, members
    );

    // For single-node clusters, immediately campaign to become Leader.
    if members.len() == 1 {
        let _ = raft.campaign();
    }

    let (tx, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = tx.send(true);
    });
    TcpRaftServer::serve(listener, raft, rx).await?;
    Ok(())
}
