//! End-to-end throughput & latency benchmark for UU-IoTDB (Rust).
//! Run with: `cargo run --release --example bench_e2e -p iotdb-datanode`

use std::time::Instant;

use iotdb_datanode::{execute_tree_statement, ClientRpcServer, ClientSession, SqlDialect};
use tsfile::device_id::DeviceID;
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::{Pagination, TsFileSequenceReader, TsValue};
use tsfile::writer::{Tablet, TsFileWriter};

fn main() -> anyhow::Result<()> {
    let dir = std::env::temp_dir().join(format!("uu-iotdb-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir)?;

    // -------------------------------------------------------------------------
    // 1. TsFile Aligned Tablet Write & Read (100,000 rows x 4 sensors = 400,000 pts)
    // -------------------------------------------------------------------------
    let tsfile_path = dir.join("bench_aligned.tsfile");
    let rows_per_tablet = 10_000usize;
    let num_tablets = 10usize;
    let total_rows = rows_per_tablet * num_tablets;
    let num_sensors = 4usize;
    let total_points = total_rows * num_sensors;

    let schemas = vec![
        MeasurementSchema::new(
            "s0",
            TSDataType::Int32,
            TSEncoding::Ts2Diff,
            CompressionType::Lz4,
            None,
        ),
        MeasurementSchema::new(
            "s1",
            TSDataType::Int64,
            TSEncoding::Ts2Diff,
            CompressionType::Lz4,
            None,
        ),
        MeasurementSchema::new(
            "s2",
            TSDataType::Float,
            TSEncoding::Gorilla,
            CompressionType::Lz4,
            None,
        ),
        MeasurementSchema::new(
            "s3",
            TSDataType::Double,
            TSEncoding::Gorilla,
            CompressionType::Lz4,
            None,
        ),
    ];

    let t0 = Instant::now();
    {
        let mut writer = TsFileWriter::new(&tsfile_path)?;
        writer.register_aligned_timeseries("root.bench.d0", schemas.clone())?;
        for batch in 0..num_tablets {
            let mut tablet = Tablet::new_tree("root.bench.d0", schemas.clone());
            let base_ts = (batch * rows_per_tablet) as i64 * 10;
            for i in 0..rows_per_tablet {
                let ts = base_ts + (i as i64) * 10;
                tablet.add_row(
                    ts,
                    vec![
                        Some(TsValue::Int32((i % 1000) as i32)),
                        Some(TsValue::Int64(ts * 2)),
                        Some(TsValue::Float(20.5 + (i % 100) as f32 * 0.1)),
                        Some(TsValue::Double(100.0 + (i % 500) as f64 * 0.01)),
                    ],
                )?;
            }
            writer.write_tree(&tablet)?;
        }
        writer.close()?;
    }
    let write_elapsed = t0.elapsed();
    let file_size = std::fs::metadata(&tsfile_path)?.len();
    let write_pts_per_sec = total_points as f64 / write_elapsed.as_secs_f64();

    let dev_id = DeviceID::from_path_str("root.bench.d0")?;
    let t1 = Instant::now();
    {
        let reader = TsFileSequenceReader::open(&tsfile_path)?;
        let res = reader.query_series(&dev_id, "s3", None, Pagination::default())?;
        assert_eq!(res.points.len(), total_rows);
    }
    let read_elapsed = t1.elapsed();
    let read_pts_per_sec = total_rows as f64 / read_elapsed.as_secs_f64();

    // -------------------------------------------------------------------------
    // 2. DataNode Tree SQL Insert + Query + Flush
    // -------------------------------------------------------------------------
    let srv = ClientRpcServer::open(dir.join("datanode"))?;
    let session = ClientSession {
        session_id: 1,
        username: "root".to_string(),
        zone_id: "UTC".to_string(),
        database: None,
        sql_dialect: SqlDialect::Tree,
        statement_ids: Default::default(),
    };
    let sql_rows = 2_000usize;
    let t2 = Instant::now();
    for i in 0..sql_rows {
        let sql = format!(
            "INSERT INTO root.bench_sql.d1(timestamp, temp, hum) VALUES ({}, {:.2}, {:.2})",
            1_000 + i * 10,
            25.0 + (i % 50) as f64 * 0.1,
            60.0 + (i % 40) as f64 * 0.2
        );
        let resp = execute_tree_statement(
            &sql,
            &session,
            &srv.auth,
            &srv.tree_schema,
            &srv.storage,
            &srv.tree_write_config,
            &srv.tree_last_cache,
        );
        assert_eq!(resp.status.code, 200);
    }
    let sql_insert_elapsed = t2.elapsed();

    let t3 = Instant::now();
    let q = execute_tree_statement(
        "SELECT temp, hum FROM root.bench_sql.d1",
        &session,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(q.status.code, 200);
    let sql_query_elapsed = t3.elapsed();

    let t4 = Instant::now();
    let fl = execute_tree_statement(
        "FLUSH",
        &session,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(fl.status.code, 200);
    let flush_elapsed = t4.elapsed();

    println!("=== UU-IoTDB Rust E2E Benchmark Results ===");
    println!(
        "1. TsFile Aligned Write ({total_points} pts, {num_sensors} cols, LZ4+Gorilla/TS_2DIFF): {:.2} ms ({:.0} pts/s, file={:.2} KiB, {:.2} bytes/pt)",
        write_elapsed.as_secs_f64() * 1000.0,
        write_pts_per_sec,
        file_size as f64 / 1024.0,
        file_size as f64 / total_points as f64,
    );
    println!(
        "2. TsFile Single-Column Read ({total_rows} pts): {:.2} ms ({:.0} pts/s)",
        read_elapsed.as_secs_f64() * 1000.0,
        read_pts_per_sec,
    );
    println!(
        "3. DataNode Tree SQL INSERT ({sql_rows} statements, WAL+RBAC+MTree): {:.2} ms ({:.0} stmts/s)",
        sql_insert_elapsed.as_secs_f64() * 1000.0,
        sql_rows as f64 / sql_insert_elapsed.as_secs_f64(),
    );
    println!(
        "4. DataNode Tree SQL SELECT ({sql_rows} rows): {:.2} ms",
        sql_query_elapsed.as_secs_f64() * 1000.0,
    );
    println!(
        "5. DataNode FLUSH (MemTable->TsFile + MTree fsync snapshot): {:.2} ms",
        flush_elapsed.as_secs_f64() * 1000.0,
    );

    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
