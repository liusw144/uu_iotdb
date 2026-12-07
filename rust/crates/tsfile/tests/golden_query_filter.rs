// Golden & java-compat tests for T1.13 query interface, filter pushdown, pruning, and pagination.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde_json::Value;
use tsfile::device_id::DeviceID;
use tsfile::filter::Filter;
use tsfile::reader::{Pagination, TsFileSequenceReader, TsValue};

fn golden_query_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("compat")
        .join("golden")
        .join("query")
}

fn golden_tsfile_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("compat")
        .join("golden")
        .join("tsfile")
}

fn run_rust_query(tsfile_name: &str, query_obj: &Value) -> (Value, tsfile::reader::QueryStats) {
    let tsfile_path = golden_tsfile_dir().join(tsfile_name);
    let reader = TsFileSequenceReader::open(&tsfile_path)
        .unwrap_or_else(|e| panic!("open {}: {e}", tsfile_path.display()));
    let dev_str = query_obj["device"].as_str().expect("device");
    let measurement = query_obj["measurement"].as_str().expect("measurement");
    let filter = query_obj
        .get("filter")
        .filter(|v| !v.is_null())
        .map(|v| Filter::from_json(v).expect("parse filter"));
    let offset = query_obj
        .get("offset")
        .and_then(|v| v.as_u64())
        .unwrap_or(0) as usize;
    let limit = query_obj
        .get("limit")
        .and_then(|v| v.as_u64())
        .map(|n| n as usize);

    let device_id = DeviceID::from_path_str(dev_str).expect("parse device_id");
    let res = reader
        .query_series(
            &device_id,
            measurement,
            filter.as_ref(),
            Pagination::new(offset, limit),
        )
        .unwrap_or_else(|e| panic!("query_series failed for {dev_str}.{measurement}: {e}"));
    (res.to_canonical_json(), res.stats)
}

#[test]
fn golden_21_filter_and_pagination_cases_match_java() {
    let qdir = golden_query_dir();
    let specs: Vec<Value> = serde_json::from_str(
        &std::fs::read_to_string(qdir.join("specs.json")).expect("read specs.json"),
    )
    .expect("parse specs.json");
    let expected_list: Vec<Value> = serde_json::from_str(
        &std::fs::read_to_string(qdir.join("expected.json")).expect("read expected.json"),
    )
    .expect("parse expected.json");
    assert!(
        specs.len() >= 20,
        "expected at least 20 filter test cases, got {}",
        specs.len()
    );

    let expected_map: BTreeMap<String, Value> = expected_list
        .into_iter()
        .map(|item| {
            (
                item["id"].as_str().unwrap().to_string(),
                item["result"].clone(),
            )
        })
        .collect();

    for spec in &specs {
        let id = spec["id"].as_str().unwrap();
        let file = spec["file"].as_str().unwrap();
        let query = &spec["query"];
        let (actual, _stats) = run_rust_query(file, query);
        let expected = expected_map
            .get(id)
            .unwrap_or_else(|| panic!("missing expected entry for {id}"));
        assert_eq!(&actual, expected, "mismatch on query case '{id}'");
    }
}

#[test]
fn statistics_pushdown_skips_chunks_and_pages() {
    let reader = TsFileSequenceReader::open(golden_tsfile_dir().join("multi_page_large.tsfile"))
        .expect("open multi_page_large.tsfile");
    let dev = DeviceID::from_path_str("root.bench.multipage").expect("device");

    // 1. Out-of-range time filter skips entire chunk(s) before decompression.
    let f_time_oob = Filter::time_gt(999_999);
    let r1 = reader
        .query_series(&dev, "val", Some(&f_time_oob), Pagination::unlimited())
        .expect("time oob");
    assert!(r1.points.is_empty());
    assert!(r1.stats.chunks_skipped >= 1);
    assert_eq!(r1.stats.chunks_scanned, 0);
    assert_eq!(r1.stats.pages_scanned, 0);

    // 2. Out-of-range value filter skips entire chunk(s).
    let f_val_oob = Filter::value_gt(TsValue::Int32(100_000));
    let r2 = reader
        .query_series(&dev, "val", Some(&f_val_oob), Pagination::unlimited())
        .expect("val oob");
    assert!(r2.points.is_empty());
    assert!(r2.stats.chunks_skipped >= 1);
    assert_eq!(r2.stats.chunks_scanned, 0);

    // 3. Narrow time filter on multi-page chunk skips non-overlapping pages.
    let f_narrow_time = Filter::time_eq(1500);
    let r3 = reader
        .query_series(&dev, "val", Some(&f_narrow_time), Pagination::unlimited())
        .expect("narrow time");
    assert_eq!(r3.points.len(), 1);
    assert_eq!(r3.points[0].0, 1500);
    assert!(
        r3.stats.pages_skipped > 0,
        "expected pages_skipped > 0, got {:?}",
        r3.stats
    );

    // 4. Narrow value filter skips pages via min/max value statistics.
    let f_narrow_val = Filter::value_gt(TsValue::Int32(600));
    let r4 = reader
        .query_series(&dev, "val", Some(&f_narrow_val), Pagination::unlimited())
        .expect("narrow val");
    assert!(!r4.points.is_empty());
    assert!(
        r4.stats.pages_skipped > 0,
        "expected pages_skipped > 0 for val_gt(600), got {:?}",
        r4.stats
    );
}

#[cfg(feature = "java-compat")]
#[test]
fn live_java_harness_query_tsfile_matches_rust() {
    use std::process::Command;

    let harness_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("compat")
        .join("java-harness")
        .join("target");
    let jar = std::fs::read_dir(&harness_dir)
        .expect("read java-harness/target")
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .find(|p| {
            p.extension().is_some_and(|e| e == "jar")
                && !p
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("original-"))
        })
        .expect("java-harness shaded jar not found");

    let specs: Vec<Value> = serde_json::from_str(
        &std::fs::read_to_string(golden_query_dir().join("specs.json")).expect("read specs.json"),
    )
    .expect("parse specs.json");

    // Group queries by tsfile so we only spawn JVM once per file (4 times total).
    let mut by_file: BTreeMap<String, Vec<(&str, Value)>> = BTreeMap::new();
    for spec in &specs {
        let id = spec["id"].as_str().unwrap();
        let file = spec["file"].as_str().unwrap().to_string();
        by_file
            .entry(file)
            .or_default()
            .push((id, spec["query"].clone()));
    }

    for (file, group) in by_file {
        let tsfile_path = golden_tsfile_dir().join(&file);
        let q_list: Vec<Value> = group.iter().map(|(_, q)| q.clone()).collect();
        let tmp_in = std::env::temp_dir().join(format!("tsfile_q_in_{file}.json"));
        let tmp_out = std::env::temp_dir().join(format!("tsfile_q_out_{file}.json"));
        std::fs::write(&tmp_in, serde_json::to_string(&q_list).unwrap()).expect("write tmp_in");

        let status = Command::new("java")
            .arg("-jar")
            .arg(&jar)
            .arg("query-tsfile")
            .arg("--in")
            .arg(&tsfile_path)
            .arg("--filter-file")
            .arg(&tmp_in)
            .arg("--out")
            .arg(&tmp_out)
            .status()
            .expect("spawn java-harness");
        assert!(status.success(), "java-harness failed for {file}");

        let java_results: Vec<Value> =
            serde_json::from_str(&std::fs::read_to_string(&tmp_out).expect("read tmp_out"))
                .expect("parse java output");
        let _ = std::fs::remove_file(&tmp_in);
        let _ = std::fs::remove_file(&tmp_out);

        for ((id, q), java_res) in group.iter().zip(java_results.iter()) {
            let (rust_res, _) = run_rust_query(&file, q);
            assert_eq!(
                &rust_res, java_res,
                "live Java vs Rust mismatch on case '{id}'"
            );
        }
    }
}
