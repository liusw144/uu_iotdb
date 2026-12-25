// End-to-end 3-node real TCP distributed query Exchange tests:
// 1. Interleaved raw time-series merge across 3 real TCP DataNode shards.
// 2. Two-phase distributed aggregation pushdown (M2.3): verifies exact global COUNT, SUM, AVG,
//    MIN_VALUE, MAX_VALUE, FIRST_VALUE, LAST_VALUE across 3 skewed shards (where naive average-of-
//    averages would fail) AND asserts wire bytes transferred are >20x smaller than full raw pull.

use std::sync::Arc;

use iotdb_common::TSStatusCode;
use iotdb_datanode::{
    ClientRpcServer, ClusterPartitionCache, DataNodeInternalRpcClient, DataNodeInternalRpcServer,
    DistributedTcpExchange, InternalRpcCommand,
};
use serde_json::json;
use tokio::net::TcpListener;
use tsfile::reader::TsValue;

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
    assert!(!merged.used_two_phase_agg);
    assert_eq!(merged.columns, vec!["root.dist.d1.temp"]);
    assert_eq!(merged.block.position_count(), 6);
    assert_eq!(merged.block.times, vec![1000, 2000, 3000, 4000, 5000, 6000]);

    let _ = tx.send(true);
    for h in handles {
        let _ = h.await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distributed_tcp_exchange_two_phase_agg_exact_and_low_wire_bytes() {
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

    // Populate 3 skewed shards via fast batch ForwardInsertTablet (3,002 points total):
    // - Shard 0: 500 pts (ts 100..=599, val = ts) + latest sentinel (ts=9999, val=888.0) -> 501 pts
    // - Shard 1: 1500 pts (ts 600..=2099, val = ts) -> 1500 pts
    // - Shard 2: 1000 pts (ts 2100..=3099, val = ts) + earliest sentinel (ts=5, val=777.0) -> 1001 pts
    // Note: Unequal counts (501 / 1500 / 1001) ensure naive average-of-averages is strictly wrong,
    // and earliest/latest sentinels sit on different shards to prove MIN_TIME/MAX_TIME pairing.
    let mut s0_ts: Vec<i64> = (100..=599).collect();
    s0_ts.push(9999);
    let mut s0_vals: Vec<serde_json::Value> = (100..=599).map(|t| json!(t as f64)).collect();
    s0_vals.push(json!(888.0));

    let s1_ts: Vec<i64> = (600..=2099).collect();
    let s1_vals: Vec<serde_json::Value> = (600..=2099).map(|t| json!(t as f64)).collect();

    let mut s2_ts: Vec<i64> = vec![5];
    s2_ts.extend(2100..=3099);
    let mut s2_vals: Vec<serde_json::Value> = vec![json!(777.0)];
    s2_vals.extend((2100..=3099).map(|t| json!(t as f64)));

    for (idx, (timestamps, values)) in [
        (0, (s0_ts, s0_vals)),
        (1, (s1_ts, s1_vals)),
        (2, (s2_ts, s2_vals)),
    ] {
        let resp = DataNodeInternalRpcClient::send(
            addrs[idx],
            &InternalRpcCommand::ForwardInsertTablet {
                device: "root.agg.d1".to_string(),
                timestamps,
                measurements: vec!["temp".to_string()],
                data_types: vec!["DOUBLE".to_string()],
                values_json: vec![values],
                is_aligned: false,
            },
        )
        .await
        .unwrap();
        assert_eq!(resp.code, TSStatusCode::SuccessStatus.code());
    }

    // Ground truth across all 3,002 points:
    let expected_count = 3002i64;
    let base_sum: f64 = (100..=3099).map(|t| t as f64).sum();
    let expected_sum = base_sum + 777.0 + 888.0;
    let expected_avg = expected_sum / (expected_count as f64);

    // 1. Two-phase pushdown query covering COUNT, SUM, AVG, MIN_VALUE, MAX_VALUE, FIRST_VALUE, LAST_VALUE.
    let agg_sql = "SELECT COUNT(temp), SUM(temp), AVG(temp), MIN_VALUE(temp), MAX_VALUE(temp), FIRST_VALUE(temp), LAST_VALUE(temp) FROM root.agg.d1";
    let agg_res = DistributedTcpExchange::query_shards(&addrs, agg_sql, "root")
        .await
        .unwrap();
    assert!(
        agg_res.used_two_phase_agg,
        "expected two-phase aggregation pushdown"
    );
    assert_eq!(agg_res.block.position_count(), 1);
    assert_eq!(
        agg_res.columns,
        vec![
            "count(root.agg.d1.temp)",
            "sum(root.agg.d1.temp)",
            "avg(root.agg.d1.temp)",
            "min_value(root.agg.d1.temp)",
            "max_value(root.agg.d1.temp)",
            "first_value(root.agg.d1.temp)",
            "last_value(root.agg.d1.temp)",
        ]
    );

    assert_eq!(
        agg_res.block.columns[0].values[0],
        Some(TsValue::Int64(expected_count))
    );
    match agg_res.block.columns[1].values[0] {
        Some(TsValue::Double(s)) => {
            assert!((s - expected_sum).abs() < 1e-6, "sum={s} vs {expected_sum}")
        }
        ref other => panic!("unexpected sum: {other:?}"),
    }
    match agg_res.block.columns[2].values[0] {
        Some(TsValue::Double(a)) => {
            assert!((a - expected_avg).abs() < 1e-6, "avg={a} vs {expected_avg}")
        }
        ref other => panic!("unexpected avg: {other:?}"),
    }
    assert_eq!(
        agg_res.block.columns[3].values[0],
        Some(TsValue::Double(100.0))
    );
    assert_eq!(
        agg_res.block.columns[4].values[0],
        Some(TsValue::Double(3099.0))
    );
    assert_eq!(
        agg_res.block.columns[5].values[0],
        Some(TsValue::Double(777.0))
    );
    assert_eq!(
        agg_res.block.columns[6].values[0],
        Some(TsValue::Double(888.0))
    );

    // 2. Compare wire bytes transferred against full raw pull (`SELECT temp FROM root.agg.d1`).
    let raw_res =
        DistributedTcpExchange::query_shards(&addrs, "SELECT temp FROM root.agg.d1", "root")
            .await
            .unwrap();
    assert!(!raw_res.used_two_phase_agg);
    assert_eq!(raw_res.block.position_count(), 3002);
    assert!(
        agg_res.wire_bytes_transferred * 20 < raw_res.wire_bytes_transferred,
        "two-phase agg wire bytes ({}) should be >20x smaller than raw pull ({})",
        agg_res.wire_bytes_transferred,
        raw_res.wire_bytes_transferred
    );

    // 3. Verify filtered two-phase aggregation (`WHERE time >= 600 AND time <= 2099`).
    let filtered = DistributedTcpExchange::query_shards(
        &addrs,
        "SELECT COUNT(temp), MIN(temp), MAX(temp), AVG(temp) FROM root.agg.d1 WHERE time >= 600 AND time <= 2099",
        "root",
    )
    .await
    .unwrap();
    assert!(filtered.used_two_phase_agg);
    assert_eq!(
        filtered.block.columns[0].values[0],
        Some(TsValue::Int64(1500))
    );
    assert_eq!(
        filtered.block.columns[1].values[0],
        Some(TsValue::Double(600.0))
    );
    assert_eq!(
        filtered.block.columns[2].values[0],
        Some(TsValue::Double(2099.0))
    );
    match filtered.block.columns[3].values[0] {
        Some(TsValue::Double(a)) => assert!((a - 1349.5).abs() < 1e-6, "filtered avg={a}"),
        ref other => panic!("unexpected filtered avg: {other:?}"),
    }

    let _ = tx.send(true);
    for h in handles {
        let _ = h.await;
    }
}
