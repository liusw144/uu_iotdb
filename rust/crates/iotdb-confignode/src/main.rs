// Ported from: iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/service/ConfigNode.java
//! Apache IoTDB 2.0.12 Rust ConfigNode server binary.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Result;
use clap::Parser;
use iotdb_confignode::ConfigNodeStateMachine;
use iotdb_consensus::{
    ConsensusGroupId, InMemoryRaftRouter, RaftNode, StateMachine, TcpRaftServer,
};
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
    #[arg(long, default_value_t = 10720)]
    consensus_port: u16,
    #[arg(long, default_value = "confignode_data")]
    data_dir: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let members: BTreeSet<i32> = [args.node_id].into_iter().collect();
    let sm = Arc::new(ConfigNodeStateMachine::default());
    let router = InMemoryRaftRouter::new();
    let raft = Arc::new(RaftNode::open(
        args.node_id,
        ConsensusGroupId::config_region(0),
        &args.data_dir,
        members,
        Arc::clone(&sm) as Arc<dyn StateMachine>,
        router,
    )?);
    let _ = raft.campaign()?;

    let addr = format!("{}:{}", args.host, args.consensus_port);
    let listener = TcpListener::bind(&addr).await?;
    info!(
        "Rust IoTDB ConfigNode (id={}) listening on {addr}",
        args.node_id
    );

    let (tx, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = tx.send(true);
    });
    TcpRaftServer::serve(listener, raft, rx).await?;
    Ok(())
}
