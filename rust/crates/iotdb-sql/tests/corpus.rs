use std::collections::BTreeMap;
use std::path::PathBuf;

use iotdb_sql::{parse_sql, AlterTableAction, AstColumnCategory, Statement};
use tsfile::enums::TSDataType;

#[test]
fn parse_ddl_show_and_invalid_statements() {
    // CREATE DATABASE
    let stmt = parse_sql(
        "CREATE DATABASE IF NOT EXISTS test_db WITH (ttl=300, time_partition_interval=100000)",
    )
    .unwrap();
    match stmt {
        Statement::CreateDB {
            name,
            if_not_exists,
            properties,
        } => {
            assert_eq!(name, "test_db");
            assert!(if_not_exists);
            assert_eq!(properties.get("ttl"), Some(&Some("300".into())));
            assert_eq!(
                properties.get("time_partition_interval"),
                Some(&Some("100000".into()))
            );
        }
        other => panic!("unexpected: {other:?}"),
    }

    // CREATE TABLE with implicit types & categories
    let stmt = parse_sql(
        "CREATE TABLE test1.table1 (time TIMESTAMP TIME COMMENT 'ts', region STRING TAG, device TAG, model ATTRIBUTE, temp FLOAT FIELD, hum DOUBLE) COMMENT 'c' WITH (TTL='INF')",
    )
    .unwrap();
    match stmt {
        Statement::CreateTable {
            target,
            columns,
            comment,
            properties,
            ..
        } => {
            assert_eq!(target.database.as_deref(), Some("test1"));
            assert_eq!(target.name, "table1");
            assert_eq!(columns.len(), 6);
            assert_eq!(columns[0].category, AstColumnCategory::Time);
            assert_eq!(columns[2].category, AstColumnCategory::Tag);
            assert_eq!(columns[2].data_type, Some(TSDataType::String));
            assert_eq!(columns[3].category, AstColumnCategory::Attribute);
            assert_eq!(columns[5].category, AstColumnCategory::Field);
            assert_eq!(columns[5].data_type, Some(TSDataType::Double));
            assert_eq!(comment.as_deref(), Some("c"));
            assert_eq!(properties.get("TTL"), Some(&Some("INF".into())));
        }
        other => panic!("unexpected: {other:?}"),
    }

    // ALTER TABLE ADD/DROP/SET PROPERTIES
    assert!(matches!(
        parse_sql("ALTER TABLE IF EXISTS db1.t1 ADD COLUMN IF NOT EXISTS speed DOUBLE FIELD")
            .unwrap(),
        Statement::AlterTable {
            if_exists: true,
            action: AlterTableAction::AddColumn {
                if_not_exists: true,
                ..
            },
            ..
        }
    ));
    assert!(matches!(
        parse_sql("ALTER TABLE t1 DROP COLUMN speed").unwrap(),
        Statement::AlterTable {
            action: AlterTableAction::DropColumn { .. },
            ..
        }
    ));
    assert!(matches!(
        parse_sql("ALTER TABLE t1 SET PROPERTIES ttl=DEFAULT").unwrap(),
        Statement::AlterTable {
            action: AlterTableAction::SetProperties { .. },
            ..
        }
    ));

    // SHOW / DESC / USE / COUNT
    assert!(matches!(
        parse_sql("SHOW DATABASES DETAILS").unwrap(),
        Statement::ShowDB { details: true }
    ));
    assert!(matches!(
        parse_sql("SHOW TABLES DETAILS FROM test1").unwrap(),
        Statement::ShowTables {
            database: Some(_),
            details: true
        }
    ));
    assert!(matches!(
        parse_sql("DESC test1.table1 DETAILS").unwrap(),
        Statement::DescribeTable { details: true, .. }
    ));
    assert!(matches!(
        parse_sql("SHOW DEVICES FROM table1 WHERE region = 'us' LIMIT 10 OFFSET 5").unwrap(),
        Statement::ShowDevices {
            limit: Some(10),
            offset: Some(5),
            ..
        }
    ));
    assert!(matches!(
        parse_sql("COUNT DEVICES FROM table1").unwrap(),
        Statement::CountDevices { .. }
    ));
    assert!(matches!(
        parse_sql("USE \"1test\"").unwrap(),
        Statement::Use { .. }
    ));

    // Invalid statements must error
    assert!(parse_sql("Create Database").is_err());
    assert!(parse_sql("create database 1test").is_err());
    assert!(parse_sql("create database a.b").is_err());
    assert!(parse_sql("use test1 shouldn't succeed because test1 doesn't exist").is_err());
    assert!(parse_sql("drop database test shouldn't succeed").is_err());
}

#[test]
fn corpus() {
    let corpus_dir =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../compat/sql-corpus/table");
    assert!(
        corpus_dir.is_dir(),
        "corpus dir not found: {}",
        corpus_dir.display()
    );

    let mut total = 0usize;
    let mut parsed_ok = 0usize;
    let mut skipped_non_sql = 0usize;
    let mut failures: Vec<(String, usize, String, String)> = Vec::new();
    let mut fail_by_prefix: BTreeMap<String, usize> = BTreeMap::new();

    let mut files: Vec<PathBuf> = std::fs::read_dir(&corpus_dir)
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|ext| ext == "sql"))
        .collect();
    files.sort();

    for file in files {
        let fname = file.file_name().unwrap().to_string_lossy().to_string();
        let content = std::fs::read_to_string(&file).unwrap();
        for (idx, raw_line) in content.lines().enumerate() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with("--") {
                continue;
            }
            // Skip IT assertion prose & tree-model setup lines extracted from TableViewITs.
            let upper = line.to_ascii_uppercase();
            if line.contains("shouldn't succeed")
                || line.contains("should fail")
                || upper.starts_with("UPDATE SHALL")
                || upper.starts_with("CREATE DATABASE ROOT.")
                || upper.starts_with("DELETE TIMESERIES")
                || upper.starts_with("SELECT LAST ")
                || upper.contains(" FROM ROOT.")
                || upper.contains(" ALIGN BY DEVICE")
                || upper == "EXPLAIN ANALYZE"
                || upper == "CREATE DATABASE"
                || line.contains(';')
            {
                skipped_non_sql += 1;
                continue;
            }
            total += 1;
            match parse_sql(line) {
                Ok(_) => parsed_ok += 1,
                Err(e) => {
                    let prefix = line
                        .split_whitespace()
                        .take(2)
                        .collect::<Vec<_>>()
                        .join(" ")
                        .to_ascii_uppercase();
                    *fail_by_prefix.entry(prefix).or_insert(0) += 1;
                    if failures.len() < 40 {
                        failures.push((fname.clone(), idx + 1, line.to_string(), e.to_string()));
                    }
                }
            }
        }
    }

    let rate = if total == 0 {
        100.0
    } else {
        (parsed_ok as f64) * 100.0 / (total as f64)
    };
    eprintln!(
        "=== IoTDB Table SQL Corpus Report ===\nTotal: {total}, Parsed OK: {parsed_ok}, Failed: {}, Skipped prose: {skipped_non_sql}, Rate: {rate:.2}%",
        total - parsed_ok
    );
    if !fail_by_prefix.is_empty() {
        let mut sorted: Vec<_> = fail_by_prefix.into_iter().collect();
        sorted.sort_by_key(|b| std::cmp::Reverse(b.1));
        eprintln!("Top failure prefixes:");
        for (k, v) in sorted.into_iter().take(15) {
            eprintln!("  {v:4}  {k}");
        }
        eprintln!("Sample failures:");
        for (f, l, s, e) in failures.iter().take(20) {
            eprintln!("  {f}:{l}: {s}\n       -> {e}");
        }
    }

    assert!(
        rate >= 98.0,
        "corpus parse rate too low: {rate:.2}% ({parsed_ok}/{total})"
    );
}
