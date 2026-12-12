//! End-to-end Criterion benchmarks for `iotdb-datanode` (Tree writes, Table SQL writes &
//! aggregations, and Flush + TsFile read latency).
//!
//! Run with: `cargo bench --manifest-path rust/Cargo.toml -p iotdb-datanode`

use criterion::{criterion_group, criterion_main, BatchSize, BenchmarkId, Criterion, Throughput};
use iotdb_datanode::{execute_tree_statement, ClientRpcServer, ClientSession, SqlDialect};

fn root_session(dialect: SqlDialect) -> ClientSession {
    ClientSession {
        session_id: 1,
        username: "root".to_string(),
        sql_dialect: dialect,
        database: None,
        zone_id: "UTC".to_string(),
        statement_ids: Default::default(),
    }
}

fn bench_tree_write_and_query(c: &mut Criterion) {
    let mut group = c.benchmark_group("datanode_tree");

    for batch_rows in [100_usize, 500_usize] {
        group.throughput(Throughput::Elements(batch_rows as u64));
        group.bench_with_input(
            BenchmarkId::new("insert_rows", batch_rows),
            &batch_rows,
            |b, &rows| {
                b.iter_batched(
                    || {
                        let dir = tempfile::tempdir().unwrap();
                        let srv = ClientRpcServer::open(dir.path()).unwrap();
                        let sess = root_session(SqlDialect::Tree);
                        let _ = execute_tree_statement(
                            "CREATE DATABASE root.bench",
                            &sess,
                            &srv.auth,
                            &srv.tree_schema,
                            &srv.storage,
                            &srv.tree_write_config,
                            &srv.tree_last_cache,
                        );
                        (dir, srv, sess)
                    },
                    |(_dir, srv, sess)| {
                        for i in 0..rows {
                            let sql = format!(
                                "INSERT INTO root.bench.d1(timestamp, temp, hum) VALUES ({}, {:.2}, {:.2})",
                                (i as i64 + 1) * 1000,
                                20.0 + (i % 50) as f64 * 0.1,
                                50.0 + (i % 30) as f64 * 0.2
                            );
                            let r = execute_tree_statement(
                                &sql,
                                &sess,
                                &srv.auth,
                                &srv.tree_schema,
                                &srv.storage,
                                &srv.tree_write_config,
                                &srv.tree_last_cache,
                            );
                            debug_assert_eq!(r.status.code, 200);
                        }
                    },
                    BatchSize::SmallInput,
                );
            },
        );
    }

    // Prepare a flushed TsFile dataset once and benchmark SELECT queries over TsFile.
    let dir = tempfile::tempdir().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sess = root_session(SqlDialect::Tree);
    let _ = execute_tree_statement(
        "CREATE DATABASE root.qbench",
        &sess,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    for i in 0..1000_i64 {
        let sql = format!(
            "INSERT INTO root.qbench.d1(timestamp, temp) VALUES ({}, {:.2})",
            (i + 1) * 1000,
            25.0 + (i % 100) as f64 * 0.05
        );
        let _ = execute_tree_statement(
            &sql,
            &sess,
            &srv.auth,
            &srv.tree_schema,
            &srv.storage,
            &srv.tree_write_config,
            &srv.tree_last_cache,
        );
    }
    srv.storage.flush_all().unwrap();

    group.bench_function("select_1000_points_from_tsfile", |b| {
        b.iter(|| {
            let r = execute_tree_statement(
                "SELECT temp FROM root.qbench.d1 WHERE time >= 100000 AND time <= 900000",
                &sess,
                &srv.auth,
                &srv.tree_schema,
                &srv.storage,
                &srv.tree_write_config,
                &srv.tree_last_cache,
            );
            debug_assert_eq!(r.status.code, 200);
        });
    });

    group.finish();
}

criterion_group!(benches, bench_tree_write_and_query);
criterion_main!(benches);
