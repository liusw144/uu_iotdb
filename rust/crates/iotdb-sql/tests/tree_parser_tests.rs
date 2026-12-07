use std::fs;
use std::path::PathBuf;

use iotdb_sql::{parse_tree_sql, TreeAlterTimeseriesOp, TreeLiteral, TreeStatement};

#[test]
fn tree_sql_ddl_dml_query_and_error_rejection() {
    // CREATE DATABASE
    let stmt = parse_tree_sql("CREATE DATABASE root.sg1 WITH (TTL=86400)").unwrap();
    assert!(matches!(
        stmt,
        TreeStatement::CreateDatabase { ref path, .. } if path == "root.sg1"
    ));

    // CREATE TIMESERIES with backticks, digit-leading segment, alias, tags & attributes
    let stmt = parse_tree_sql(
        "CREATE TIMESERIES root.sg.`a.b`.001(temp) WITH DATATYPE=FLOAT, ENCODING=GORILLA, COMPRESSOR=SNAPPY TAGS(city='beijing') ATTRIBUTES(unit='C')",
    )
    .unwrap();
    match stmt {
        TreeStatement::CreateTimeseries {
            path,
            alias,
            data_type,
            encoding,
            compressor,
            tags,
            attributes,
            ..
        } => {
            assert_eq!(path, "root.sg.`a.b`.001");
            assert_eq!(alias.as_deref(), Some("temp"));
            assert_eq!(data_type, "FLOAT");
            assert_eq!(encoding.as_deref(), Some("GORILLA"));
            assert_eq!(compressor.as_deref(), Some("SNAPPY"));
            assert_eq!(tags, vec![("city".to_string(), "beijing".to_string())]);
            assert_eq!(attributes, vec![("unit".to_string(), "C".to_string())]);
        }
        other => panic!("unexpected: {other:?}"),
    }

    // CREATE ALIGNED TIMESERIES
    let stmt = parse_tree_sql(
        "CREATE ALIGNED TIMESERIES root.sg.d2(s1 INT32 encoding=RLE, s2(vel) DOUBLE compressor=LZ4)",
    )
    .unwrap();
    match stmt {
        TreeStatement::CreateAlignedTimeseries {
            device_path,
            measurements,
        } => {
            assert_eq!(device_path, "root.sg.d2");
            assert_eq!(measurements.len(), 2);
            assert_eq!(measurements[0].name, "s1");
            assert_eq!(measurements[0].data_type, "INT32");
            assert_eq!(measurements[1].alias.as_deref(), Some("vel"));
            assert_eq!(measurements[1].data_type, "DOUBLE");
        }
        other => panic!("unexpected: {other:?}"),
    }

    // ALTER TIMESERIES
    let stmt = parse_tree_sql(
        "ALTER TIMESERIES root.sg.d1.s1 UPSERT ALIAS=t1 TAGS(k1=v1) ATTRIBUTES(a1=b1)",
    )
    .unwrap();
    assert!(matches!(
        stmt,
        TreeStatement::AlterTimeseries {
            op: TreeAlterTimeseriesOp::Upsert { alias: Some(_), .. },
            ..
        }
    ));

    // INSERT INTO ... ALIGNED VALUES ...
    let stmt = parse_tree_sql(
        "INSERT INTO root.sg.d2(timestamp, s1, s2) ALIGNED VALUES (1000, 42, -3.14), (2000, NULL, 2.5)",
    )
    .unwrap();
    match stmt {
        TreeStatement::Insert {
            device_path,
            is_aligned,
            columns,
            rows,
        } => {
            assert_eq!(device_path, "root.sg.d2");
            assert!(is_aligned);
            assert_eq!(columns, vec!["timestamp", "s1", "s2"]);
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0][0], TreeLiteral::Int(1000));
            assert_eq!(rows[0][1], TreeLiteral::Int(42));
            assert_eq!(rows[1][1], TreeLiteral::Null);
        }
        other => panic!("unexpected: {other:?}"),
    }

    // SELECT with ALIGN BY DEVICE, GROUP BY, FILL, LIMIT, SLIMIT
    let stmt = parse_tree_sql(
        "SELECT avg(s1) AS a1, s2 FROM root.sg.* WHERE time >= 100 GROUP BY ([0, 1000), 100ms) FILL(PREVIOUS) ORDER BY time DESC LIMIT 10 OFFSET 2 SLIMIT 5 SOFFSET 1 ALIGN BY DEVICE",
    )
    .unwrap();
    match stmt {
        TreeStatement::Select(sel) => {
            assert_eq!(sel.select_items.len(), 2);
            assert_eq!(sel.select_items[0].alias.as_deref(), Some("a1"));
            assert_eq!(sel.from_paths, vec!["root.sg.*"]);
            assert!(sel.where_clause.is_some());
            assert!(sel.group_by.is_some());
            assert!(sel.fill.is_some());
            assert_eq!(sel.limit, Some(10));
            assert_eq!(sel.offset, Some(2));
            assert_eq!(sel.slimit, Some(5));
            assert_eq!(sel.soffset, Some(1));
            assert!(sel.align_by_device);
        }
        other => panic!("unexpected: {other:?}"),
    }

    // Invalid SQL statements MUST be rejected.
    for invalid in [
        "",
        "   ",
        "FOOBAR root.sg",
        "CREATE TIMESERIES root.sg.d1.s1",
        "INSERT root.sg.d1(time, s1) VALUES (1, 1)",
        "SELECT s1 FROM root.sg.d1 WHERE (s1 > 1",
        "SELECT s1 FROM root.sg.d1 WHERE s1 = 'unterminated",
        "SELECT FROM root.sg.d1",
    ] {
        assert!(
            parse_tree_sql(invalid).is_err(),
            "expected error for invalid SQL: {invalid:?}"
        );
    }
}

#[test]
fn tree_sql_corpus_parse_rate_exceeds_98_percent() {
    let corpus_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../compat/sql-corpus/tree");
    assert!(
        corpus_dir.exists(),
        "tree SQL corpus dir not found: {}",
        corpus_dir.display()
    );

    let mut total = 0usize;
    let mut passed = 0usize;
    let mut sample_failures = Vec::new();

    for entry in fs::read_dir(&corpus_dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().and_then(|e| e.to_str()) != Some("sql") {
            continue;
        }
        let content = fs::read_to_string(&path).unwrap();
        for raw_line in content.lines() {
            let line = raw_line.trim();
            if line.is_empty() {
                continue;
            }
            total += 1;
            match parse_tree_sql(line) {
                Ok(_) => passed += 1,
                Err(e) => {
                    if sample_failures.len() < 30 {
                        sample_failures.push(format!(
                            "{}: {} => {}",
                            path.file_name().unwrap().to_string_lossy(),
                            line,
                            e
                        ));
                    }
                }
            }
        }
    }

    let rate = (passed as f64) * 100.0 / (total as f64);
    eprintln!(
        "Tree SQL corpus: {passed}/{total} parsed ({rate:.2}%), failures={}",
        total - passed
    );
    for f in &sample_failures {
        eprintln!("  FAIL: {f}");
    }
    assert!(
        total >= 3000,
        "expected >= 3000 tree SQL statements, got {total}"
    );
    assert!(
        rate >= 98.0,
        "tree SQL corpus parse rate {rate:.2}% is below 98.0% ({passed}/{total})"
    );
}
