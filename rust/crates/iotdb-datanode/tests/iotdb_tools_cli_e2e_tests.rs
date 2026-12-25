// End-to-end integration tests for M6.2 `iotdb-tools` batch CLI toolset & shell completions:
// - `import-data` (Tree & Table CSV ingestion)
// - `export-data` (Tree & Table SELECT -> CSV export)
// - `load-tsfile` (`LOAD '<path>'` via REST)
// - `export-schema` & `import-schema` (roundtrip Tree & Table DDL between two DataNodes)
// - `shell` formatted ASCII output & `complete_shell_input` SQL/meta-command completions.

use std::sync::Arc;

use iotdb_datanode::{ClientRpcServer, RestServer};
use iotdb_tools::{
    complete_shell_input, execute_sql_statement, export_data_csv, export_schema_sql,
    import_data_csv, import_schema_sql, load_tsfile_remote, BatchConnConfig, ShellConfig,
};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tsfile::device_id::DeviceID;
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;
use tsfile::writer::{ChunkWriter, TsFileIOWriter};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn iotdb_tools_batch_import_export_load_schema_and_shell_e2e() {
    let dir = tempdir().unwrap();

    // Boot Source DataNode (dn1) and Target DataNode (dn2) for schema migration test.
    let dn1 = Arc::new(ClientRpcServer::open(dir.path().join("dn1")).unwrap());
    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p1 = l1.local_addr().unwrap().port();
    let (tx1, rx1) = tokio::sync::watch::channel(false);
    let h1 = tokio::spawn({
        let r = Arc::new(RestServer::new(Arc::clone(&dn1)));
        async move {
            let _ = r.serve(l1, rx1).await;
        }
    });

    let dn2 = Arc::new(ClientRpcServer::open(dir.path().join("dn2")).unwrap());
    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p2 = l2.local_addr().unwrap().port();
    let (tx2, rx2) = tokio::sync::watch::channel(false);
    let h2 = tokio::spawn({
        let r = Arc::new(RestServer::new(Arc::clone(&dn2)));
        async move {
            let _ = r.serve(l2, rx2).await;
        }
    });

    let work_dir = dir.path().to_path_buf();

    // Run blocking CLI batch utilities inside spawn_blocking so Tokio REST servers stay responsive.
    tokio::task::spawn_blocking(move || {
        // 1. Shell completion helper.
        let comps = complete_shell_input("SHOW ");
        assert!(comps.contains(&"SHOW PIPES"));
        assert!(comps.contains(&"SHOW TRIGGERS"));
        assert!(comps.contains(&"SHOW CONTINUOUS QUERIES"));
        assert!(complete_shell_input("\\").contains(&"\\complete"));

        let tree_cfg1 = BatchConnConfig {
            host: "127.0.0.1".into(),
            port: p1,
            username: "root".into(),
            password: "root".into(),
            dialect: "tree".into(),
            database: None,
        };

        // 2. Tree `import-data` from CSV.
        let in_csv = work_dir.join("tree_in.csv");
        std::fs::write(
            &in_csv,
            "Time,root.cli.d1.temp,root.cli.d1.status\n1000,22.5,ok\n2000,24.0,warm\n",
        )
        .unwrap();
        let imp = import_data_csv(&tree_cfg1, &in_csv, None).unwrap();
        assert_eq!(imp.rows_imported, 2);

        // 3. Tree `export-data` to CSV and verify exact content.
        let out_csv = work_dir.join("tree_out.csv");
        let exp = export_data_csv(
            &tree_cfg1,
            "SELECT temp, status FROM root.cli.d1",
            &out_csv,
        )
        .unwrap();
        assert_eq!(exp.rows_exported, 2);
        let csv_text = std::fs::read_to_string(&out_csv).unwrap();
        assert!(csv_text.contains("1000,22.5,ok"), "{csv_text}");
        assert!(csv_text.contains("2000,24,warm") || csv_text.contains("2000,24.0,warm"), "{csv_text}");

        // 4. `load-tsfile` remote into dn1.
        let tsfile_path = work_dir.join("external_batch.tsfile");
        {
            let mut w = TsFileIOWriter::new(&tsfile_path).unwrap();
            let dev = DeviceID::from_path_str("root.loaded.d1").unwrap();
            w.start_chunk_group(dev).unwrap();
            let mut cw = ChunkWriter::new(MeasurementSchema::new(
                "val".to_string(),
                TSDataType::Double,
                TSEncoding::Plain,
                CompressionType::Uncompressed,
                None,
            ))
            .unwrap();
            cw.write(5000, &TsValue::Double(77.5)).unwrap();
            let ch = cw.finish_chunk().unwrap().unwrap();
            w.write_chunk(&ch).unwrap();
            w.end_chunk_group().unwrap();
            w.end_file().unwrap();
        }
        let load_msg = load_tsfile_remote(&tree_cfg1, &tsfile_path, Some("none"), Some(1)).unwrap();
        assert!(!load_msg.is_empty());

        // Verify via interactive shell single-shot query with ASCII table rendering.
        let shell_out = execute_sql_statement(
            &ShellConfig {
                host: "127.0.0.1".into(),
                port: p1,
                username: "root".into(),
                password: "root".into(),
                dialect: "tree".into(),
                database: None,
                execute: None,
            },
            "SELECT val FROM root.loaded.d1",
        )
        .unwrap();
        assert!(shell_out.contains("77.5"), "{shell_out}");
        assert!(shell_out.contains("Total line number = 1"), "{shell_out}");

        // 5. `export-schema` from dn1 -> `import-schema` into dn2 (Tree model).
        let schema_sql = work_dir.join("tree_schema.sql");
        let es = export_schema_sql(&tree_cfg1, &schema_sql).unwrap();
        assert!(es.statements_exported >= 3);

        let tree_cfg2 = BatchConnConfig {
            host: "127.0.0.1".into(),
            port: p2,
            username: "root".into(),
            password: "root".into(),
            dialect: "tree".into(),
            database: None,
        };
        let is = import_schema_sql(&tree_cfg2, &schema_sql).unwrap();
        assert_eq!(is.statements_executed, es.statements_exported);

        // Verify dn2 now has root.cli.d1.temp timeseries!
        let dn2_ts = execute_sql_statement(
            &ShellConfig {
                host: "127.0.0.1".into(),
                port: p2,
                username: "root".into(),
                password: "root".into(),
                dialect: "tree".into(),
                database: None,
                execute: None,
            },
            "SHOW TIMESERIES root.cli.**",
        )
        .unwrap();
        assert!(dn2_ts.contains("root.cli.d1.temp"), "{dn2_ts}");

        // 6. Table-model schema export/import + CSV import/export roundtrip.
        let tbl_cfg1 = BatchConnConfig {
            host: "127.0.0.1".into(),
            port: p1,
            username: "root".into(),
            password: "root".into(),
            dialect: "table".into(),
            database: Some("tdb".into()),
        };
        let tbl_init_sql = work_dir.join("tbl_init.sql");
        std::fs::write(
            &tbl_init_sql,
            "CREATE DATABASE tdb;\nCREATE TABLE tdb.metrics (time TIMESTAMP TIME, host STRING TAG, cpu DOUBLE FIELD);\n",
        )
        .unwrap();
        import_schema_sql(&tbl_cfg1, &tbl_init_sql).unwrap();

        let tbl_in_csv = work_dir.join("tbl_in.csv");
        std::fs::write(&tbl_in_csv, "time,host,cpu\n1000,h1,55.5\n2000,h2,88.0\n").unwrap();
        let timp = import_data_csv(&tbl_cfg1, &tbl_in_csv, Some("tdb.metrics")).unwrap();
        assert_eq!(timp.rows_imported, 2);

        let tbl_out_csv = work_dir.join("tbl_out.csv");
        let texp = export_data_csv(
            &tbl_cfg1,
            "SELECT host, cpu FROM tdb.metrics ORDER BY time ASC",
            &tbl_out_csv,
        )
        .unwrap();
        assert_eq!(texp.rows_exported, 2);
        let tcsv = std::fs::read_to_string(&tbl_out_csv).unwrap();
        assert!(tcsv.contains("h1,55.5"), "{tcsv}");
        assert!(tcsv.contains("h2,88"), "{tcsv}");

        let tbl_schema_out = work_dir.join("tbl_schema.sql");
        let tes = export_schema_sql(&tbl_cfg1, &tbl_schema_out).unwrap();
        assert!(tes.statements_exported >= 2);
        let tbl_cfg2 = BatchConnConfig {
            host: "127.0.0.1".into(),
            port: p2,
            username: "root".into(),
            password: "root".into(),
            dialect: "table".into(),
            database: Some("tdb".into()),
        };
        let tis = import_schema_sql(&tbl_cfg2, &tbl_schema_out).unwrap();
        assert_eq!(tis.statements_executed, tes.statements_exported);
    })
    .await
    .unwrap();

    let _ = tx1.send(true);
    let _ = tx2.send(true);
    let _ = h1.await;
    let _ = h2.await;
}
