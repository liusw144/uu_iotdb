// Integration tests for M6.1:
// - `OBJECT` binary large-object type end-to-end across Tree & Table DDL/INSERT/FLUSH/SELECT
// - Multi-tier Hot/Warm/Cold `TieredStoragePolicy` migration with pin safety and sidecar preservation
// - Per-database & per-table fine-grained Last Cache switches and invalidation versioning.

use std::sync::Arc;

use iotdb_datanode::{ClientRpcServer, RestServer};
use iotdb_query::{TableDeviceLastCache, TreeLastCache};
use iotdb_storage::{
    StorageTier, TierDirConfig, TieredStoragePolicy, TsFileManager, TsFileResource,
};
use serde_json::Value;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tsfile::device_id::DeviceID;
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::{TsFileSequenceReader, TsValue};
use tsfile::writer::{ChunkWriter, TsFileIOWriter};

fn b64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3F) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 0x3F) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

async fn rest_post(
    addr: std::net::SocketAddr,
    path: &str,
    user: &str,
    pass: &str,
    body_json: &str,
) -> Value {
    let creds = b64_encode(format!("{user}:{pass}").as_bytes());
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {creds}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_json}",
        body_json.len()
    );
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    s.read_to_end(&mut buf).await.unwrap();
    let raw = String::from_utf8_lossy(&buf);
    let (_, body) = raw
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| panic!("invalid HTTP response: {raw}"));
    serde_json::from_str(body).unwrap_or_else(|e| panic!("invalid JSON `{body}`: {e}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn object_column_tree_and_table_end_to_end_read_write_after_flush() {
    let dir = tempdir().unwrap();
    let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let rest_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_addr = rest_l.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let h_rest = tokio::spawn({
        let r = Arc::new(RestServer::new(Arc::clone(&server)));
        let rx = rx.clone();
        async move {
            let _ = r.serve(rest_l, rx).await;
        }
    });

    // 1. Tree-model OBJECT timeseries: create -> insert -> flush -> query.
    for sql in [
        "CREATE DATABASE root.obj",
        "CREATE TIMESERIES root.obj.d1.payload WITH DATATYPE=OBJECT, ENCODING=PLAIN",
        "INSERT INTO root.obj.d1(timestamp, payload) VALUES (1000, 'binary_obj_v1')",
        "INSERT INTO root.obj.d1(timestamp, payload) VALUES (2000, 'binary_obj_v2')",
    ] {
        let r = rest_post(
            rest_addr,
            "/rest/v2/nonQuery",
            "root",
            "root",
            &serde_json::json!({ "sql": sql }).to_string(),
        )
        .await;
        assert_eq!(r["code"], 200, "tree sql={sql} resp={r}");
    }
    server.storage.flush_all().unwrap();

    let qt = rest_post(
        rest_addr,
        "/rest/v2/query",
        "root",
        "root",
        r#"{"sql":"SELECT payload FROM root.obj.d1"}"#,
    )
    .await;
    assert_eq!(qt["timestamps"], serde_json::json!([1000, 2000]), "{qt}");
    assert_eq!(
        qt["values"][0],
        serde_json::json!(["binary_obj_v1", "binary_obj_v2"]),
        "{qt}"
    );

    // 2. Table-model OBJECT column: create -> insert -> flush -> query.
    for sql in [
        "CREATE DATABASE objdb",
        "CREATE TABLE objdb.assets (time TIMESTAMP TIME, id STRING TAG, data OBJECT FIELD)",
        "INSERT INTO objdb.assets (time, id, data) VALUES (1000, 'a1', 'table_object_payload')",
    ] {
        let r = rest_post(
            rest_addr,
            "/rest/table/v1/nonQuery",
            "root",
            "root",
            &serde_json::json!({ "sql": sql }).to_string(),
        )
        .await;
        assert_eq!(r["code"], 200, "table sql={sql} resp={r}");
    }
    server.storage.flush_all().unwrap();

    let qtbl = rest_post(
        rest_addr,
        "/rest/table/v1/query",
        "root",
        "root",
        r#"{"sql":"SELECT id, data FROM objdb.assets","database":"objdb"}"#,
    )
    .await;
    assert_eq!(qtbl["dataset"][0][0], "a1", "{qtbl}");
    assert_eq!(qtbl["dataset"][0][1], "table_object_payload", "{qtbl}");

    let _ = tx.send(true);
    let _ = h_rest.await;
}

fn write_dummy_tsfile(path: &std::path::Path, ts: i64, val: f64) -> TsFileResource {
    let mut w = TsFileIOWriter::new(path).unwrap();
    let dev = DeviceID::from_path_str("root.tier.d1").unwrap();
    w.start_chunk_group(dev.clone()).unwrap();
    let mut cw = ChunkWriter::new(MeasurementSchema::new(
        "s1".to_string(),
        TSDataType::Double,
        TSEncoding::Plain,
        CompressionType::Uncompressed,
        None,
    ))
    .unwrap();
    cw.write(ts, &TsValue::Double(val)).unwrap();
    let ch = cw.finish_chunk().unwrap().unwrap();
    w.write_chunk(&ch).unwrap();
    w.end_chunk_group().unwrap();
    w.end_file().unwrap();

    let mut res = TsFileResource::new(path.to_path_buf(), true);
    res.update_time(&dev, ts);
    res.serialize_to_file().unwrap();
    res
}

#[test]
fn tiered_storage_hot_warm_cold_migration_respects_pins_and_preserves_readability() {
    let dir = tempdir().unwrap();
    let hot = dir.path().join("hot");
    let warm = dir.path().join("warm");
    let cold = dir.path().join("cold");
    std::fs::create_dir_all(&hot).unwrap();

    let policy = TieredStoragePolicy::new(vec![
        TierDirConfig {
            tier: StorageTier::Hot,
            dir: hot.clone(),
            max_age_ms: Some(10_000),
            max_bytes: None,
        },
        TierDirConfig {
            tier: StorageTier::Warm,
            dir: warm.clone(),
            max_age_ms: Some(100_000),
            max_bytes: None,
        },
        TierDirConfig {
            tier: StorageTier::Cold,
            dir: cold.clone(),
            max_age_ms: None,
            max_bytes: None,
        },
    ])
    .unwrap();

    let now_ms = 1_000_000i64;
    let p_hot = hot.join("1-1-0-0.tsfile");
    let p_warm = hot.join("2-2-0-0.tsfile");
    let p_cold = hot.join("3-3-0-0.tsfile");

    let mut mgr = TsFileManager::new();
    mgr.add(0, write_dummy_tsfile(&p_hot, now_ms - 1_000, 1.0));
    mgr.add(0, write_dummy_tsfile(&p_warm, now_ms - 50_000, 2.0));
    mgr.add(0, write_dummy_tsfile(&p_cold, now_ms - 500_000, 3.0));

    // Pin the cold candidate first: migration must skip it while moving warm file to Warm.
    let guard = mgr.pin_files_with_guard(vec![p_cold.clone()]);
    let r1 = policy.migrate_eligible_files(&mut mgr, now_ms).unwrap();
    assert_eq!(r1.migrated_files, 1);
    assert_eq!(r1.skipped_pinned_or_active, 1);
    assert!(p_hot.exists());
    assert!(!p_warm.exists());
    assert!(warm.join("2-2-0-0.tsfile").exists());
    assert!(warm.join("2-2-0-0.tsfile.resource").exists());
    assert!(p_cold.exists(), "pinned file must not be migrated");

    // Unpin cold candidate and migrate again -> moves Hot -> Cold.
    drop(guard);
    let r2 = policy.migrate_eligible_files(&mut mgr, now_ms).unwrap();
    assert_eq!(r2.migrated_files, 1);
    assert!(!p_cold.exists());
    assert!(cold.join("3-3-0-0.tsfile").exists());
    assert!(cold.join("3-3-0-0.tsfile.resource").exists());
    assert_eq!(r2.per_tier_counts.get(&StorageTier::Hot), Some(&1));
    assert_eq!(r2.per_tier_counts.get(&StorageTier::Warm), Some(&1));
    assert_eq!(r2.per_tier_counts.get(&StorageTier::Cold), Some(&1));

    // Verify all relocated files in TsFileManager are readable from their new tier paths.
    for res in mgr.all_sequence_files() {
        let reader = TsFileSequenceReader::open(&res.tsfile_path).unwrap();
        assert_eq!(reader.all_devices_with_is_aligned().unwrap().len(), 1);
    }
}

#[test]
fn last_cache_fine_grained_per_db_and_per_table_toggle_and_invalidation() {
    // 1. TreeLastCache per-database toggle + invalidation versioning.
    let tree_cache = TreeLastCache::new();
    tree_cache.update(
        "root.db1.d1.s1",
        1000,
        TsValue::Double(1.0),
        TSDataType::Double,
    );
    tree_cache.update(
        "root.db2.d1.s1",
        1000,
        TsValue::Double(2.0),
        TSDataType::Double,
    );
    assert!(tree_cache.get("root.db1.d1.s1").is_some());
    assert!(tree_cache.get("root.db2.d1.s1").is_some());

    let v0 = tree_cache.invalidation_version();
    tree_cache.set_database_enabled("root.db1", false);
    assert!(tree_cache.invalidation_version() > v0);
    assert!(tree_cache.get("root.db1.d1.s1").is_none());
    assert!(tree_cache.get("root.db2.d1.s1").is_some());

    // Updates while disabled are ignored.
    tree_cache.update(
        "root.db1.d1.s1",
        2000,
        TsValue::Double(9.0),
        TSDataType::Double,
    );
    assert!(tree_cache.get("root.db1.d1.s1").is_none());

    // Re-enabling resumes caching.
    tree_cache.set_database_enabled("root.db1", true);
    tree_cache.update(
        "root.db1.d1.s1",
        3000,
        TsValue::Double(3.0),
        TSDataType::Double,
    );
    assert_eq!(tree_cache.get("root.db1.d1.s1").unwrap().0, 3000);

    // 2. TableDeviceLastCache per-table & per-database toggles.
    let tbl_cache = TableDeviceLastCache::new();
    tbl_cache.update_if_newer("db1", "t1", "d1", "temp", 1000, TsValue::Double(10.0));
    tbl_cache.update_if_newer("db1", "t2", "d1", "temp", 1000, TsValue::Double(20.0));
    tbl_cache.update_if_newer("db2", "t1", "d1", "temp", 1000, TsValue::Double(30.0));

    let tv0 = tbl_cache.invalidation_version();
    tbl_cache.set_table_enabled("db1", "t1", false);
    assert!(tbl_cache.invalidation_version() > tv0);
    assert!(tbl_cache.get("db1", "t1", "d1", "temp").is_none());
    assert!(tbl_cache.get("db1", "t2", "d1", "temp").is_some());
    assert!(tbl_cache.get("db2", "t1", "d1", "temp").is_some());

    tbl_cache.set_database_enabled("db2", false);
    assert!(tbl_cache.get("db2", "t1", "d1", "temp").is_none());
    assert!(tbl_cache.get("db1", "t2", "d1", "temp").is_some());
}
