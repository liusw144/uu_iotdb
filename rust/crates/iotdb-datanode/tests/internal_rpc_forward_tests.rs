// Real TCP DataNodeInternalRpcServer + DataNodeInternalRpcClient end-to-end test:
// - Cross-node SQL write forwarding over live TCP (`ForwardSqlWrite`)
// - Remote cluster partition/schema cache invalidation over live TCP (`InvalidateTableCache`)

use std::sync::Arc;

use iotdb_common::TSStatusCode;
use iotdb_datanode::{
    execute_tree_statement, ClientRpcServer, ClientSession, ClusterPartitionCache,
    DataNodeInternalRpcClient, DataNodeInternalRpcServer, InternalRpcCommand, SqlDialect, TsBlock,
};
use tokio::net::TcpListener;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn internal_rpc_forwards_sql_write_and_invalidates_cache_over_real_tcp() {
    let dir = tempfile::tempdir().unwrap();
    let owner_node = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let owner_cache = Arc::new(ClusterPartitionCache::new());
    owner_cache.put_table_schema("factory", "metrics", "{\"cols\":[\"v\"]}".to_string());

    let internal_srv = Arc::new(DataNodeInternalRpcServer::new(
        Arc::clone(&owner_node),
        Arc::clone(&owner_cache),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let handle = tokio::spawn({
        let s = Arc::clone(&internal_srv);
        async move {
            let _ = s.serve(listener, rx).await;
        }
    });

    // 1. Forward SQL INSERT from Coordinator DataNode -> Owner DataNode over real TCP.
    let fwd_resp = DataNodeInternalRpcClient::send(
        addr,
        &InternalRpcCommand::ForwardSqlWrite {
            database: "root.fwd_db".to_string(),
            sql: "INSERT INTO root.fwd_db.d1(timestamp, temp) VALUES (1000, 36.5)".to_string(),
        },
    )
    .await
    .unwrap();
    assert_eq!(fwd_resp.code, TSStatusCode::SuccessStatus.code());

    // Verify row is persisted and queryable on Owner DataNode.
    let session = ClientSession {
        session_id: 1,
        username: "root".to_string(),
        zone_id: "UTC".to_string(),
        database: None,
        sql_dialect: SqlDialect::Tree,
        statement_ids: Default::default(),
    };
    let q = execute_tree_statement(
        "SELECT temp FROM root.fwd_db.d1",
        &session,
        &owner_node.auth,
        &owner_node.tree_schema,
        &owner_node.storage,
        &owner_node.tree_write_config,
        &owner_node.tree_last_cache,
    );
    assert_eq!(q.status.code, 200);
    let blk = TsBlock::deserialize_from_bytes(&q.query_result.unwrap()[0]).unwrap();
    assert_eq!(blk.position_count(), 1);

    // 2. Send remote cache invalidation over real TCP.
    let inv = DataNodeInternalRpcClient::send(
        addr,
        &InternalRpcCommand::InvalidateTableCache {
            database: "factory".to_string(),
            table: "metrics".to_string(),
        },
    )
    .await
    .unwrap();
    assert_eq!(inv.code, TSStatusCode::SuccessStatus.code());
    assert!(owner_cache.get_table_schema("factory", "metrics").is_none());

    let _ = tx.send(true);
    let _ = handle.await;
}
