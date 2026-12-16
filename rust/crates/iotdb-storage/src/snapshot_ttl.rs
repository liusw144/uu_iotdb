// Ported from:
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/schema/ttl/TTLCache.java#TTLCache
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/snapshot/SnapshotTaker.java#SnapshotTaker
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/snapshot/SnapshotLoader.java#SnapshotLoader

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use iotdb_common::{PartialPath, Result};

use crate::compaction_scheduler::TsFileIdentifier;
use crate::data_region::DataRegion;
use crate::tsfile_resource::TsFileResource;

pub const INFINITE_TTL: i64 = i64::MAX;
pub const SNAPSHOT_LOG_FILENAME: &str = "snapshot.log";

/// Manages path-based TTL rules (`TTLCache.java`).
///
/// More specific (longer) matching path prefixes override broader prefixes.
#[derive(Debug, Default, Clone)]
pub struct TTLManager {
    /// Path pattern (e.g. `"root.sg.**"`, `"root.sg.d1.**"`) -> TTL in milliseconds (`i64::MAX` = infinite).
    rules: BTreeMap<String, i64>,
}

impl TTLManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_ttl(&mut self, path_pattern: impl Into<String>, ttl_ms: i64) {
        self.rules.insert(path_pattern.into(), ttl_ms);
    }

    pub fn unset_ttl(&mut self, path_pattern: &str) {
        self.rules.remove(path_pattern);
    }

    /// Resolves the effective TTL (in ms) for `device_path`, picking the most specific matching rule.
    pub fn get_ttl_for_device(&self, device_path: &str) -> i64 {
        let Ok(target) = PartialPath::parse(device_path) else {
            return INFINITE_TTL;
        };
        let mut best_len: usize = 0;
        let mut best_ttl: i64 = INFINITE_TTL;
        for (pat_str, &ttl) in &self.rules {
            let Ok(pat) = PartialPath::parse(pat_str) else {
                continue;
            };
            if pat.match_full_path(&target) && pat_str.len() >= best_len {
                best_len = pat_str.len();
                best_ttl = ttl;
            }
        }
        best_ttl
    }

    /// Computes the inclusive TTL lower bound timestamp `now_ms - ttl_ms` (or `None` if infinite).
    pub fn ttl_lower_bound(now_ms: i64, ttl_ms: i64) -> Option<i64> {
        if ttl_ms == INFINITE_TTL || ttl_ms < 0 {
            None
        } else {
            Some(now_ms.saturating_sub(ttl_ms))
        }
    }
}

/// Removes completely expired unpinned TsFiles (`max_end_time < ttl_lower_bound`) from disk for a `DataRegion`.
pub fn purge_expired_tsfiles(region: &mut DataRegion, ttl_lower_bound: i64) -> Result<usize> {
    let mut expired_paths: Vec<PathBuf> = Vec::new();
    for res in region
        .tsfile_manager()
        .all_sequence_files()
        .into_iter()
        .chain(region.tsfile_manager().all_unsequence_files())
    {
        if res.max_end_time() < ttl_lower_bound
            && !region.tsfile_manager().is_pinned(&res.tsfile_path)
        {
            expired_paths.push(res.tsfile_path.clone());
        }
    }
    if !expired_paths.is_empty() {
        // Evict cached reader file handles BEFORE unlinking files on disk (critical on Windows).
        region.tsfile_manager_mut().remove_by_paths(&expired_paths);
    }
    for path in &expired_paths {
        let _ = fs::remove_file(path);
        let _ = fs::remove_file(format!("{}.resource", path.to_string_lossy()));
        let _ = fs::remove_file(format!("{}.mods2", path.to_string_lossy()));
        let _ = fs::remove_file(format!("{}.mods", path.to_string_lossy()));
    }
    Ok(expired_paths.len())
}

/// Summary returned by [`SnapshotTaker::take_snapshot`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotSummary {
    pub snapshot_dir: PathBuf,
    pub files_copied: usize,
}

/// Creates a point-in-time snapshot of a [`DataRegion`] matching IoTDB 2.0.12's directory layout
/// (`SnapshotTaker.java`):
/// `<snapshot_dir>/{sequence,unsequence}/<database>/<regionId>/<timePartition>/<tsfile>[.resource|.mods2]`
/// plus `<snapshot_dir>/snapshot.log`.
pub struct SnapshotTaker;

impl SnapshotTaker {
    pub fn take_snapshot(region: &mut DataRegion, snapshot_dir: &Path) -> Result<SnapshotSummary> {
        // Flush active MemTables first so snapshot is consistent on disk.
        region.sync_flush()?;
        fs::create_dir_all(snapshot_dir)?;

        let all_files: Vec<TsFileResource> = region
            .tsfile_manager()
            .all_sequence_files()
            .into_iter()
            .chain(region.tsfile_manager().all_unsequence_files())
            .cloned()
            .collect();

        let mut log_lines = Vec::new();
        let mut files_copied = 0usize;

        for res in &all_files {
            if !res.tsfile_path.exists() {
                continue;
            }
            let ident = TsFileIdentifier::from_path(&res.tsfile_path)?;
            let space = if ident.is_seq {
                "sequence"
            } else {
                "unsequence"
            };
            let dest_dir = snapshot_dir
                .join(space)
                .join(&ident.database)
                .join(&ident.region_id)
                .join(&ident.time_partition_id);
            fs::create_dir_all(&dest_dir)?;

            // Hard-link (with copy fallback) .tsfile, .resource, and .mods2 if present.
            for suffix in ["", ".resource", ".mods2", ".mods"] {
                let src = PathBuf::from(format!("{}{suffix}", res.tsfile_path.to_string_lossy()));
                if src.exists() {
                    let dst = dest_dir.join(format!("{}{suffix}", ident.filename));
                    link_or_copy(&src, &dst)?;
                    files_copied += 1;
                }
            }
            log_lines.push(ident.format_log_token());
        }

        let log_path = snapshot_dir.join(SNAPSHOT_LOG_FILENAME);
        let mut f = File::create(&log_path)?;
        for line in &log_lines {
            writeln!(f, "{line}")?;
        }
        f.sync_data()?;

        Ok(SnapshotSummary {
            snapshot_dir: snapshot_dir.to_path_buf(),
            files_copied,
        })
    }
}

/// Restores a snapshot created by [`SnapshotTaker`] into a target datanode directory
/// (`SnapshotLoader.java`).
pub struct SnapshotLoader;

impl SnapshotLoader {
    pub fn load_snapshot(snapshot_dir: &Path, target_datanode_dir: &Path) -> Result<usize> {
        let log_path = snapshot_dir.join(SNAPSHOT_LOG_FILENAME);
        let text = fs::read_to_string(&log_path)?;
        let mut restored = 0usize;
        for raw_line in text.lines() {
            let line = raw_line.trim();
            if line.is_empty() {
                continue;
            }
            let tokens: Vec<&str> = line.split_whitespace().collect();
            let Some(ident) = TsFileIdentifier::parse_log_tokens(&tokens) else {
                continue;
            };
            let space = if ident.is_seq {
                "sequence"
            } else {
                "unsequence"
            };
            let src_base = snapshot_dir
                .join(space)
                .join(&ident.database)
                .join(&ident.region_id)
                .join(&ident.time_partition_id)
                .join(&ident.filename);
            let dst_base = ident.resolve_path(target_datanode_dir);
            if let Some(parent) = dst_base.parent() {
                fs::create_dir_all(parent)?;
            }
            for suffix in ["", ".resource", ".mods2", ".mods"] {
                let src = PathBuf::from(format!("{}{suffix}", src_base.to_string_lossy()));
                if src.exists() {
                    let dst = PathBuf::from(format!("{}{suffix}", dst_base.to_string_lossy()));
                    link_or_copy(&src, &dst)?;
                    restored += 1;
                }
            }
        }
        Ok(restored)
    }
}

fn link_or_copy(src: &Path, dst: &Path) -> Result<()> {
    if dst.exists() {
        let _ = fs::remove_file(dst);
    }
    if fs::hard_link(src, dst).is_err() {
        fs::copy(src, dst)?;
    }
    Ok(())
}
