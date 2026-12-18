//! P0 production readiness tests:
//! 1. Real RBAC auth across Thrift `openSession`, `SessionManager::open_session`, and Table REST
//!    (custom users, rotated `root` password, persistence across restart, audit failure tracking).
//! 2. 50-cycle abrupt crash-recovery consistency loop across writes, flushes, and compactions.
//! 3. Corrupted `.resource` auto-rebuild and corrupted `.tsfile`/`.wal` quarantine on startup.

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use iotdb_datanode::{
    execute_tree_statement, ClientRpcServer, ClientSession, RestServer, SqlDialect, TsBlock,
};
use iotdb_thrift::client::{TsOpenSessionReq, TsProtocolVersion};
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tsfile::reader::TsValue;

fn root_session() -> ClientSession {
    ClientSession {
        session_id: 1,
        username: "root".to_string(),
        sql_dialect: SqlDialect::Tree,
        database: None,
        zone_id: "UTC".to_string(),
        statement_ids: Default::default(),
    }
}

fn open_session_rpc(
    srv: &ClientRpcServer,
    user: &str,
    pass: &str,
) -> iotdb_thrift::client::TsOpenSessionResp {
    srv.open_session_req(TsOpenSessionReq {
        client_protocol: TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
        zone_id: "UTC".into(),
        username: user.to_string().into(),
        password: Some(pass.to_string().into()),
        configuration: None,
    })
}

#[tokio::test]
async fn p0_1_real_rbac_auth_for_custom_users_and_rotated_root_password_across_thrift_and_rest() {
    let dir = tempdir().unwrap();
    {
        let srv = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
        let sess = root_session();

        // Create custom user `alice` and rotate `root` password via Authorizer.
        srv.auth.create_user("alice", "alice_secret_123").unwrap();
        srv.auth
            .alter_user_password("root", "root_rotated_999")
            .unwrap();

        // 1. Old hardcoded `root/root` must now be REJECTED on both Thrift openSession and SessionManager::open_session!
        let old_rpc = open_session_rpc(&srv, "root", "root");
        assert_ne!(old_rpc.status.code, 200);
        assert!(old_rpc.session_id.is_none());
        assert!(srv
            .sessions
            .open_session("root", Some("root"), "UTC", SqlDialect::Tree, None)
            .is_err());

        // 2. Rotated `root` password and custom user `alice` must SUCCEED on both!
        let new_root_rpc = open_session_rpc(&srv, "root", "root_rotated_999");
        assert_eq!(new_root_rpc.status.code, 200);
        assert!(new_root_rpc.session_id.is_some());

        let alice_rpc = open_session_rpc(&srv, "alice", "alice_secret_123");
        assert_eq!(alice_rpc.status.code, 200);
        assert!(alice_rpc.session_id.is_some());
        assert!(srv
            .sessions
            .open_session(
                "alice",
                Some("alice_secret_123"),
                "UTC",
                SqlDialect::Table,
                None
            )
            .is_ok());

        // 3. Table REST `/rest/table/v1/query` must accept `alice` (previously failed due to hardcoded root/root)!
        let rest = Arc::new(RestServer::new(Arc::clone(&srv)));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::watch::channel(false);
        let task = tokio::spawn(async move {
            let _ = rest.serve(listener, rx).await;
        });

        // Base64("alice:alice_secret_123") == "YWxpY2U6YWxpY2Vfc2VjcmV0XzEyMw=="
        let body = "{\"sql\":\"SHOW DATABASES\"}";
        let http_req = format!(
            "POST /rest/table/v1/query HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic YWxpY2U6YWxpY2Vfc2VjcmV0XzEyMw==\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(http_req.as_bytes()).await.unwrap();
        let mut resp_bytes = Vec::new();
        s.read_to_end(&mut resp_bytes).await.unwrap();
        let resp_str = String::from_utf8_lossy(&resp_bytes);
        assert!(
            resp_str.contains("200 OK") && !resp_str.contains("\"code\":800"),
            "custom user alice must succeed on /rest/table/v1/query: {resp_str}"
        );

        let _ = tx.send(true);
        let _ = task.await;
        assert!(srv.audit.auth_failures_total() >= 1);
        let _ = sess;
    }

    // 4. Restart DataNode and verify rotated root password & alice persist cleanly.
    let srv2 = ClientRpcServer::open(dir.path()).unwrap();
    assert_ne!(open_session_rpc(&srv2, "root", "root").status.code, 200);
    assert_eq!(
        open_session_rpc(&srv2, "root", "root_rotated_999")
            .status
            .code,
        200
    );
    assert_eq!(
        open_session_rpc(&srv2, "alice", "alice_secret_123")
            .status
            .code,
        200
    );
}

#[test]
fn p0_3_fifty_cycle_crash_recovery_consistency_across_writes_flushes_and_compactions() {
    let dir = tempdir().unwrap();
    let sess = root_session();
    let mut expected: BTreeMap<i64, f64> = BTreeMap::new();

    {
        let srv = ClientRpcServer::open(dir.path()).unwrap();
        assert_eq!(
            execute_tree_statement(
                "CREATE DATABASE root.crash",
                &sess,
                &srv.auth,
                &srv.tree_schema,
                &srv.storage,
                &srv.tree_write_config,
                &srv.tree_last_cache,
            )
            .status
            .code,
            200
        );
        assert_eq!(
            execute_tree_statement(
                "CREATE TIMESERIES root.crash.d0.temp WITH DATATYPE=DOUBLE",
                &sess,
                &srv.auth,
                &srv.tree_schema,
                &srv.storage,
                &srv.tree_write_config,
                &srv.tree_last_cache,
            )
            .status
            .code,
            200
        );
    }

    for cycle in 0..50usize {
        // Open DataNode, perform sequential + out-of-order writes, selectively flush/compact,
        // then drop WITHOUT flushing the final WAL batch (abrupt crash simulation).
        {
            let srv = ClientRpcServer::open(dir.path()).unwrap();
            for i in 0..10i64 {
                let ts = (cycle as i64) * 100 + i * 10;
                let val = (cycle as f64) * 10.0 + i as f64 + 0.25;
                let sql =
                    format!("INSERT INTO root.crash.d0(timestamp, temp) VALUES ({ts}, {val})");
                assert_eq!(
                    execute_tree_statement(
                        &sql,
                        &sess,
                        &srv.auth,
                        &srv.tree_schema,
                        &srv.storage,
                        &srv.tree_write_config,
                        &srv.tree_last_cache,
                    )
                    .status
                    .code,
                    200
                );
                expected.insert(ts, val);
            }
            if cycle % 3 == 0 {
                srv.storage.flush_all().unwrap();
            }
            if cycle % 7 == 0 {
                let _ = srv.storage.compact_all(2, 10).unwrap();
            }
            // Write an out-of-order overwrite into WAL right before abrupt drop (never flushed!).
            if cycle > 0 {
                let ooo_ts = ((cycle - 1) as i64) * 100 + 20;
                let ooo_val = 9000.0 + cycle as f64;
                let sql = format!(
                    "INSERT INTO root.crash.d0(timestamp, temp) VALUES ({ooo_ts}, {ooo_val})"
                );
                assert_eq!(
                    execute_tree_statement(
                        &sql,
                        &sess,
                        &srv.auth,
                        &srv.tree_schema,
                        &srv.storage,
                        &srv.tree_write_config,
                        &srv.tree_last_cache,
                    )
                    .status
                    .code,
                    200
                );
                expected.insert(ooo_ts, ooo_val);
            }
        }

        // Reopen and verify every single point matches ground truth with 0 data loss!
        let srv_check = ClientRpcServer::open(dir.path()).unwrap();
        let resp = execute_tree_statement(
            "SELECT temp FROM root.crash.d0",
            &sess,
            &srv_check.auth,
            &srv_check.tree_schema,
            &srv_check.storage,
            &srv_check.tree_write_config,
            &srv_check.tree_last_cache,
        );
        assert_eq!(resp.status.code, 200);
        let blk = TsBlock::deserialize_from_bytes(&resp.query_result.unwrap()[0]).unwrap();
        assert_eq!(
            blk.position_count(),
            expected.len(),
            "cycle {cycle}: row count mismatch after crash recovery"
        );
        for (idx, (&exp_t, &exp_v)) in expected.iter().enumerate() {
            assert_eq!(
                blk.times[idx], exp_t,
                "cycle {cycle} idx {idx} time mismatch"
            );
            assert_eq!(
                blk.columns[0].values[idx],
                Some(TsValue::Double(exp_v)),
                "cycle {cycle} idx {idx} value mismatch"
            );
        }
    }
}

#[test]
fn p0_4_corrupted_resource_rebuilds_and_corrupted_tsfile_or_wal_is_quarantined_on_boot() {
    let dir = tempdir().unwrap();
    let sess = root_session();

    let (file0, file1, wal_dir): (PathBuf, PathBuf, PathBuf) = {
        let srv = ClientRpcServer::open(dir.path()).unwrap();
        assert_eq!(
            execute_tree_statement(
                "CREATE DATABASE root.corrupt",
                &sess,
                &srv.auth,
                &srv.tree_schema,
                &srv.storage,
                &srv.tree_write_config,
                &srv.tree_last_cache,
            )
            .status
            .code,
            200
        );
        for (t, v) in [(1000, 10.0), (2000, 20.0)] {
            let sql = format!("INSERT INTO root.corrupt.d0(timestamp, temp) VALUES ({t}, {v})");
            assert_eq!(
                execute_tree_statement(
                    &sql,
                    &sess,
                    &srv.auth,
                    &srv.tree_schema,
                    &srv.storage,
                    &srv.tree_write_config,
                    &srv.tree_last_cache,
                )
                .status
                .code,
                200
            );
        }
        srv.storage.flush_all().unwrap();
        for (t, v) in [(3000, 30.0), (4000, 40.0)] {
            let sql = format!("INSERT INTO root.corrupt.d0(timestamp, temp) VALUES ({t}, {v})");
            assert_eq!(
                execute_tree_statement(
                    &sql,
                    &sess,
                    &srv.auth,
                    &srv.tree_schema,
                    &srv.storage,
                    &srv.tree_write_config,
                    &srv.tree_last_cache,
                )
                .status
                .code,
                200
            );
        }
        srv.storage.flush_all().unwrap();

        let reg = srv.storage.get_or_open_tree_region("root.corrupt").unwrap();
        let files: Vec<PathBuf> = reg
            .lock()
            .tsfile_manager()
            .all_sequence_files()
            .iter()
            .map(|r| r.tsfile_path.clone())
            .collect();
        assert_eq!(files.len(), 2);
        let wdir = dir.path().join("wal").join("root.corrupt-0");
        (files[0].clone(), files[1].clone(), wdir)
    };

    // 1. Corrupt `file0.tsfile.resource` with garbage bytes while `file0.tsfile` stays intact ->
    //    must automatically rebuild `.resource` on startup with zero data loss!
    let res0 = PathBuf::from(format!("{}.resource", file0.to_string_lossy()));
    fs::write(&res0, b"CORRUPTED_RESOURCE_BYTES").unwrap();
    {
        let srv = ClientRpcServer::open(dir.path()).unwrap();
        let resp = execute_tree_statement(
            "SELECT temp FROM root.corrupt.d0",
            &sess,
            &srv.auth,
            &srv.tree_schema,
            &srv.storage,
            &srv.tree_write_config,
            &srv.tree_last_cache,
        );
        assert_eq!(resp.status.code, 200);
        let blk = TsBlock::deserialize_from_bytes(&resp.query_result.unwrap()[0]).unwrap();
        assert_eq!(blk.times, vec![1000, 2000, 3000, 4000]);
    }

    // 2. Irreparably corrupt `file1.tsfile` (after WAL GC) AND inject a corrupted `.wal` file ->
    //    DataNode must still boot cleanly, quarantine both bad files, and serve healthy `file0`!
    if wal_dir.exists() {
        let _ = fs::remove_dir_all(&wal_dir);
    }
    fs::write(&file1, b"TOTALLY_CORRUPTED_TSFILE_GARBAGE_BYTES_1234567890").unwrap();
    fs::create_dir_all(&wal_dir).unwrap();
    let bad_wal = wal_dir.join("_999-0-0.wal");
    fs::write(&bad_wal, b"BROKEN_WAL_HEADER_GARBAGE").unwrap();

    let srv_after = ClientRpcServer::open(dir.path()).unwrap();
    let resp = execute_tree_statement(
        "SELECT temp FROM root.corrupt.d0",
        &sess,
        &srv_after.auth,
        &srv_after.tree_schema,
        &srv_after.storage,
        &srv_after.tree_write_config,
        &srv_after.tree_last_cache,
    );
    assert_eq!(resp.status.code, 200);
    let blk = TsBlock::deserialize_from_bytes(&resp.query_result.unwrap()[0]).unwrap();
    assert_eq!(blk.times, vec![1000, 2000]);

    let quarantined_ts = PathBuf::from(format!("{}.corrupted", file1.to_string_lossy()));
    let quarantined_wal = PathBuf::from(format!("{}.corrupted", bad_wal.to_string_lossy()));
    assert!(
        quarantined_ts.exists(),
        "corrupted TsFile must be quarantined"
    );
    assert!(
        quarantined_wal.exists(),
        "corrupted WAL file must be quarantined"
    );
}
