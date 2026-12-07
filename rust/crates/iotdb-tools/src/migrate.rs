// Cluster online migration verification (`iotdb-tools cluster-verify`).

use std::path::Path;

use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Result of comparing source (Java) and target (Rust) cluster dumps during online migration.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClusterVerifyReport {
    pub database: String,
    pub matched: bool,
    pub source_series_count: usize,
    pub target_series_count: usize,
    pub source_point_count: usize,
    pub target_point_count: usize,
    pub diffs: Vec<String>,
}

/// Compares two canonical `storage-dump` JSON files (or two data directories) for zero-diff
/// online cluster migration verification.
pub fn verify_cluster_dumps(
    source_data_dir: impl AsRef<Path>,
    target_data_dir: impl AsRef<Path>,
    database: &str,
) -> Result<ClusterVerifyReport> {
    let src = iotdb_storage::dump_database_storage(source_data_dir.as_ref(), database)?;
    let dst = iotdb_storage::dump_database_storage(target_data_dir.as_ref(), database)?;
    Ok(compare_dump_values(database, &src, &dst))
}

pub fn compare_dump_values(database: &str, src: &Value, dst: &Value) -> ClusterVerifyReport {
    let (src_series, src_pts) = count_dump_stats(src);
    let (dst_series, dst_pts) = count_dump_stats(dst);
    let mut diffs = Vec::new();
    if src != dst {
        if src_series != dst_series {
            diffs.push(format!(
                "series count mismatch: source={src_series}, target={dst_series}"
            ));
        }
        if src_pts != dst_pts {
            diffs.push(format!(
                "point count mismatch: source={src_pts}, target={dst_pts}"
            ));
        }
        if diffs.is_empty() {
            diffs.push("canonical storage dump JSON content differs".to_string());
        }
    }
    ClusterVerifyReport {
        database: database.to_string(),
        matched: diffs.is_empty(),
        source_series_count: src_series,
        target_series_count: dst_series,
        source_point_count: src_pts,
        target_point_count: dst_pts,
        diffs,
    }
}

fn count_dump_stats(v: &Value) -> (usize, usize) {
    let mut series = 0usize;
    let mut pts = 0usize;
    if let Some(arr) = v.get("series").and_then(|s| s.as_array()) {
        series = arr.len();
        for item in arr {
            if let Some(p) = item.get("points").and_then(|x| x.as_array()) {
                pts += p.len();
            }
        }
    } else if let Some(obj) = v.as_object() {
        for val in obj.values() {
            if let Some(arr) = val.as_array() {
                series += 1;
                pts += arr.len();
            }
        }
    }
    (series, pts)
}
