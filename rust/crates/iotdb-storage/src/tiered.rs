// Ported from Apache IoTDB 2.0.12:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/rescon/disk/TierManager.java
//! Multi-tier (Hot / Warm / Cold) storage policy and safe TsFile tier migration.
//!
//! Uses `TsFileManager` pinning checks and `delete_or_defer_files` so migrations never delete
//! open handles on Windows or race with active queries / compactions.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use serde::{Deserialize, Serialize};

use crate::tsfile_resource::{TsFileManager, TsFileResourceStatus, MODS2_SUFFIX, RESOURCE_SUFFIX};

/// Logical storage temperature tier ordered from fastest (`Hot`) to archival (`Cold`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum StorageTier {
    Hot,
    Warm,
    Cold,
}

impl StorageTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hot => "HOT",
            Self::Warm => "WARM",
            Self::Cold => "COLD",
        }
    }
}

/// Configuration for a single tier directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TierDirConfig {
    pub tier: StorageTier,
    pub dir: PathBuf,
    /// Optional age threshold in ms: files whose `max_end_time` is older than `now - max_age_ms`
    /// are demoted to the next colder tier.
    pub max_age_ms: Option<i64>,
    /// Optional capacity watermark in bytes for this tier; when exceeded, oldest closed files
    /// demote to the next colder tier.
    pub max_bytes: Option<u64>,
}

/// Summary returned by [`TieredStoragePolicy::migrate_eligible_files`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TierMigrationReport {
    pub migrated_files: usize,
    pub bytes_moved: u64,
    pub skipped_pinned_or_active: usize,
    pub per_tier_counts: BTreeMap<StorageTier, usize>,
}

/// Multi-directory Hot/Warm/Cold storage policy (`TierManager`).
#[derive(Debug, Clone)]
pub struct TieredStoragePolicy {
    tiers: Vec<TierDirConfig>,
}

impl TieredStoragePolicy {
    pub fn new(mut tiers: Vec<TierDirConfig>) -> Result<Self> {
        if tiers.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "TieredStoragePolicy requires at least one tier",
            ));
        }
        tiers.sort_by_key(|t| t.tier);
        Ok(Self { tiers })
    }

    pub fn tiers(&self) -> &[TierDirConfig] {
        &self.tiers
    }

    pub fn dir_for(&self, tier: StorageTier) -> Option<&Path> {
        self.tiers
            .iter()
            .find(|t| t.tier == tier)
            .map(|t| t.dir.as_path())
    }

    /// Determines the target tier for a closed file given its `max_end_time` and current `now_ms`.
    pub fn select_target_tier_by_age(&self, file_max_end_time: i64, now_ms: i64) -> StorageTier {
        let age = now_ms.saturating_sub(file_max_end_time);
        let mut idx = 0usize;
        while idx + 1 < self.tiers.len() {
            if let Some(limit) = self.tiers[idx].max_age_ms {
                if age >= limit {
                    idx += 1;
                    continue;
                }
            }
            break;
        }
        self.tiers[idx].tier
    }

    /// Evaluates all closed `Normal` TsFiles in `manager` and safely migrates eligible files
    /// across Hot -> Warm -> Cold directories (preserving `.resource` and `.mods2` sidecars,
    /// skipping pinned files, updating `TsFileManager` paths, and deferring old handle removal).
    pub fn migrate_eligible_files(
        &self,
        manager: &mut TsFileManager,
        now_ms: i64,
    ) -> Result<TierMigrationReport> {
        for t in &self.tiers {
            fs::create_dir_all(&t.dir).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("create tier dir {}: {e}", t.dir.display()),
                )
            })?;
        }

        // Snapshot candidate files ordered oldest-first so capacity demotion moves coldest files first.
        struct Candidate {
            old_path: PathBuf,
            max_end_time: i64,
            size_bytes: u64,
            current_tier_idx: usize,
        }

        let mut candidates = Vec::new();
        let mut tier_used_bytes = vec![0u64; self.tiers.len()];
        let mut report = TierMigrationReport::default();

        let all_files: Vec<(PathBuf, TsFileResourceStatus, i64)> = manager
            .all_sequence_files()
            .into_iter()
            .chain(manager.all_unsequence_files())
            .map(|r| (r.tsfile_path.clone(), r.status, r.max_end_time()))
            .collect();

        for (path, status, max_end_time) in all_files {
            // Longest-prefix match so nested tier paths (e.g. `/data` vs `/data/warm`) classify accurately.
            let cur_idx = self
                .tiers
                .iter()
                .enumerate()
                .filter(|(_, t)| path.starts_with(&t.dir))
                .max_by_key(|(_, t)| t.dir.as_os_str().len())
                .map(|(idx, _)| idx)
                .unwrap_or(0);
            let sz = fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
            tier_used_bytes[cur_idx] = tier_used_bytes[cur_idx].saturating_add(sz);

            if status != TsFileResourceStatus::Normal || manager.is_pinned(&path) {
                report.skipped_pinned_or_active += 1;
                continue;
            }
            candidates.push(Candidate {
                old_path: path,
                max_end_time,
                size_bytes: sz,
                current_tier_idx: cur_idx,
            });
        }

        candidates.sort_by_key(|c| c.max_end_time);

        for c in candidates {
            let age_tier = self.select_target_tier_by_age(c.max_end_time, now_ms);
            let mut target_idx = self
                .tiers
                .iter()
                .position(|t| t.tier == age_tier)
                .unwrap_or(c.current_tier_idx);

            // Also apply capacity watermark demotion if current tier exceeds `max_bytes`.
            let mut probe_idx = c.current_tier_idx.max(target_idx);
            while probe_idx + 1 < self.tiers.len() {
                if let Some(cap) = self.tiers[probe_idx].max_bytes {
                    if tier_used_bytes[probe_idx] > cap {
                        probe_idx += 1;
                        continue;
                    }
                }
                break;
            }
            target_idx = target_idx.max(probe_idx);

            if target_idx == c.current_tier_idx {
                continue;
            }
            // Preserve relative directory hierarchy (`<seq|unseq>/<db>/<region>/<partition>/<fname>`)
            // so migrated files never collide across partitions/regions.
            let rel_path = match c.old_path.strip_prefix(&self.tiers[c.current_tier_idx].dir) {
                Ok(rel) => rel.to_path_buf(),
                Err(_) => match c.old_path.file_name() {
                    Some(fname) => PathBuf::from(fname),
                    None => continue,
                },
            };
            let new_path = self.tiers[target_idx].dir.join(rel_path);
            if new_path == c.old_path {
                continue;
            }
            if let Some(parent) = new_path.parent() {
                fs::create_dir_all(parent).map_err(|e| {
                    IoTDBError::status(
                        TSStatusCode::InternalServerError,
                        format!("create tier subdir {}: {e}", parent.display()),
                    )
                })?;
            }

            // Copy TsFile + optional sidecars safely to target tier (works across filesystems & Windows).
            copy_file_atomic(&c.old_path, &new_path)?;
            let mut to_remove = vec![c.old_path.clone()];

            let old_res = PathBuf::from(format!("{}{RESOURCE_SUFFIX}", c.old_path.display()));
            if old_res.exists() {
                let new_res = PathBuf::from(format!("{}{RESOURCE_SUFFIX}", new_path.display()));
                copy_file_atomic(&old_res, &new_res)?;
                to_remove.push(old_res);
            }
            let old_mods = PathBuf::from(format!("{}{MODS2_SUFFIX}", c.old_path.display()));
            if old_mods.exists() {
                let new_mods = PathBuf::from(format!("{}{MODS2_SUFFIX}", new_path.display()));
                copy_file_atomic(&old_mods, &new_mods)?;
                to_remove.push(old_mods);
            }

            // Update TsFileManager & reader cache, then defer-delete old files safely.
            manager.relocate_file(&c.old_path, new_path);
            manager.delete_or_defer_files(&to_remove);

            tier_used_bytes[c.current_tier_idx] =
                tier_used_bytes[c.current_tier_idx].saturating_sub(c.size_bytes);
            tier_used_bytes[target_idx] = tier_used_bytes[target_idx].saturating_add(c.size_bytes);
            report.migrated_files += 1;
            report.bytes_moved = report.bytes_moved.saturating_add(c.size_bytes);
        }

        // Compute final per-tier file counts using longest-prefix matching.
        for r in manager
            .all_sequence_files()
            .into_iter()
            .chain(manager.all_unsequence_files())
        {
            let tier = self
                .tiers
                .iter()
                .filter(|t| r.tsfile_path.starts_with(&t.dir))
                .max_by_key(|t| t.dir.as_os_str().len())
                .map(|t| t.tier)
                .unwrap_or(self.tiers[0].tier);
            *report.per_tier_counts.entry(tier).or_insert(0) += 1;
        }
        Ok(report)
    }
}

fn copy_file_atomic(src: &Path, dst: &Path) -> Result<()> {
    let tmp = PathBuf::from(format!("{}.tier.tmp", dst.display()));
    fs::copy(src, &tmp).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::InternalServerError,
            format!("copy {} -> {}: {e}", src.display(), tmp.display()),
        )
    })?;
    if let Ok(f) = fs::OpenOptions::new().write(true).open(&tmp) {
        let _ = f.sync_all();
    }
    if dst.exists() {
        let _ = fs::remove_file(dst);
    }
    fs::rename(&tmp, dst).map_err(|e| {
        let _ = fs::remove_file(&tmp);
        IoTDBError::status(
            TSStatusCode::InternalServerError,
            format!("rename {} -> {}: {e}", tmp.display(), dst.display()),
        )
    })?;
    Ok(())
}
