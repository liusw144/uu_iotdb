// End-to-end 3-node real TCP distributed query Exchange test:
// - Spins up 3 independent DataNodes with live TCP `DataNodeInternalRpcServer`s
// - Distributes interleaved time-partitioned rows across all 3 shards via `ForwardSqlWrite`
// - Fans out `SELECT temp FROM root.dist.d1` via `DistributedTcpExchange::query_shards`
//   over real TCP and verifies time-ordered merge across all 3 shards!

use std::sync::Arc;

use iotdb_common::TSStatusCode;
use iotdb_datanode::{
    ClientRpcServer, ClusterPartitionCache, DataNodeInternalRpcClient, DataNodeInternalRpcServer,
    DistributedTcpExchange, InternalRpcCommand,
};
use tokio::net::TcpListener;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distributed_tcp_exchange_merges_interleaved_rows_across_3_datanodes() {
    let dir = tempfile::tempdir().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let mut addrs = Vec::new();
    let mut handles = Vec::new();

    for i in 1..=3 {
        let srv = Arc::new(ClientRpcServer::open(dir.path().join(format!("dn{i}"))).unwrap());
        let internal = Arc::new(DataNodeInternalRpcServer::new(
            srv,
            Arc::new(ClusterPartitionCache::new()),
        ));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        addrs.push(listener.local_addr().unwrap());
        let node_rx = rx.clone();
        handles.push(tokio::spawn(async move {
            let _ = internal.serve(listener, node_rx).await;
        }));
    }

    // Write interleaved timestamps across the 3 shards over real TCP:
    // DN1: t=1000, 4000 | DN2: t=2000, 5000 | DN3: t=3000, 6000
    let shard_writes = [
        (0usize, 1000i64, 10.0f64),
        (1, 2000, 20.0),
        (2, 3000, 30.0),
        (0, 4000, 40.0),
        (1, 5000, 50.0),
        (2, 6000, 60.0),
    ];
    for (shard_idx, ts, val) in shard_writes {
        let resp = DataNodeInternalRpcClient::send(
            addrs[shard_idx],
            &InternalRpcCommand::ForwardSqlWrite {
                database: "root.dist".to_string(),
                sql: format!("INSERT INTO root.dist.d1(timestamp, temp) VALUES ({ts}, {val:.1})"),
            },
        )
        .await
        .unwrap();
        assert_eq!(resp.code, TSStatusCode::SuccessStatus.code());
    }

    // Fan out distributed query across all 3 real TCP DataNodes and verify merged order.
    let merged =
        DistributedTcpExchange::query_shards(&addrs, "SELECT temp FROM root.dist.d1", "root")
            .await
            .unwrap();
    assert_eq!(merged.columns, vec!["root.dist.d1.temp"]);
    assert_eq!(merged.block.position_count(), 6);
    assert_eq!(merged.block.times, vec![1000, 2000, 3000, 4000, 5000, 6000]);

    let _ = tx.send(true);
    for h in handles {
        let _ = h.await;
    }
}
