//! Multi-threaded mixed write/query/flush/compaction soak test harness for UU-IoTDB.
//! Run with: `cargo run --release --manifest-path rust/Cargo.toml --example soak_test -p iotdb-datanode -- --threads 4 --rounds 100`

use std::sync::Arc;
use std::time::Instant;

use clap::Parser;
use iotdb_datanode::{execute_tree_statement, ClientRpcServer, ClientSession, SqlDialect, TsBlock};

#[derive(Debug, Parser)]
#[command(
    name = "soak_test",
    about = "UU-IoTDB multi-threaded soak & stability harness"
)]
struct Args {
    /// Number of concurrent writer threads
    #[arg(long, default_value_t = 4)]
    threads: usize,
    /// Number of insert rows per writer thread
    #[arg(long, default_value_t = 100)]
    rounds: usize,
    /// MemTable auto-flush threshold in KiB
    #[arg(long, default_value_t = 64)]
    memtable_flush_kb: u64,
}

fn root_session(id: i64) -> ClientSession {
    ClientSession {
        session_id: id,
        username: "root".to_string(),
        zone_id: "UTC".to_string(),
        database: None,
        sql_dialect: SqlDialect::Tree,
        statement_ids: Default::default(),
    }
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let dir = std::env::temp_dir().join(format!("uu-iotdb-soak-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let srv = Arc::new(ClientRpcServer::open(&dir)?);
    srv.storage
        .set_memtable_flush_threshold(args.memtable_flush_kb * 1024);

    let start = Instant::now();
    let mut handles = Vec::new();
    for tid in 0..args.threads {
        let s = Arc::clone(&srv);
        let rounds = args.rounds;
        handles.push(std::thread::spawn(move || {
            let sess = root_session(tid as i64 + 1);
            for r in 0..rounds {
                let ts = (r as i64 + 1) * 100;
                let sql = format!(
                    "INSERT INTO root.soak.d{tid}(timestamp, val) VALUES ({ts}, {:.2})",
                    (tid * 1000 + r) as f64 * 0.5
                );
                let resp = execute_tree_statement(
                    &sql,
                    &sess,
                    &s.auth,
                    &s.tree_schema,
                    &s.storage,
                    &s.tree_write_config,
                    &s.tree_last_cache,
                );
                assert_eq!(resp.status.code, 200, "write failed: {:?}", resp.status);
                if r % 25 == 24 {
                    let q = execute_tree_statement(
                        &format!("SELECT val FROM root.soak.d{tid}"),
                        &sess,
                        &s.auth,
                        &s.tree_schema,
                        &s.storage,
                        &s.tree_write_config,
                        &s.tree_last_cache,
                    );
                    assert_eq!(q.status.code, 200);
                }
            }
        }));
    }
    for h in handles {
        h.join().expect("soak worker thread panicked");
    }

    srv.storage.flush_all()?;
    let compacted = srv.storage.compact_all(2, 16)?;
    let elapsed = start.elapsed();

    // Verify 100% row integrity across all devices.
    let sess = root_session(999);
    let mut verified_rows = 0usize;
    for tid in 0..args.threads {
        let q = execute_tree_statement(
            &format!("SELECT val FROM root.soak.d{tid}"),
            &sess,
            &srv.auth,
            &srv.tree_schema,
            &srv.storage,
            &srv.tree_write_config,
            &srv.tree_last_cache,
        );
        assert_eq!(q.status.code, 200);
        let blk = TsBlock::deserialize_from_bytes(&q.query_result.unwrap()[0])?;
        assert_eq!(blk.position_count(), args.rounds);
        verified_rows += blk.position_count();
    }

    println!("=== UU-IoTDB Soak Test PASSED ===");
    println!(
        "threads={}, rounds/thread={}, verified_rows={}, elapsed={:.2} ms",
        args.threads,
        args.rounds,
        verified_rows,
        elapsed.as_secs_f64() * 1000.0
    );
    println!(
        "auto_flushes={}, compactions={}, tsfiles_remaining={}, memtable_bytes={}",
        srv.storage.auto_flushes_total(),
        compacted,
        srv.storage.total_tsfiles(),
        srv.storage.total_memtable_bytes()
    );

    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
