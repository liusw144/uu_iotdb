// Ported from: iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/
//! Read-only in-place upgrade pre-flight check (`upgrade-check`) and metadata rollback backup.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use tsfile::reader::TsFileSequenceReader;

/// Diagnostic report produced by `iotdb-tools upgrade-check --data-dir <dir>`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpgradeCheckReport {
    pub data_dir: String,
    pub compatible: bool,
    pub tsfile_count: usize,
    pub resource_count: usize,
    pub mods_count: usize,
    pub wal_count: usize,
    pub metadata_files: usize,
    pub warnings: Vec<String>,
    pub blocking_issues: Vec<String>,
}

/// Manifest saved alongside metadata backup for one-click rollback.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RollbackManifest {
    pub source_data_dir: String,
    pub files: Vec<String>,
}

/// Scans an existing Java IoTDB 2.0.12 (or Rust) data directory in strictly read-only mode
/// and reports compatibility issues before in-place upgrade.
pub fn run_upgrade_check(data_dir: impl AsRef<Path>) -> Result<UpgradeCheckReport> {
    let root = data_dir.as_ref();
    let mut report = UpgradeCheckReport {
        data_dir: root.display().to_string(),
        compatible: true,
        tsfile_count: 0,
        resource_count: 0,
        mods_count: 0,
        wal_count: 0,
        metadata_files: 0,
        warnings: Vec::new(),
        blocking_issues: Vec::new(),
    };

    if !root.exists() {
        report.compatible = false;
        report
            .blocking_issues
            .push(format!("data directory does not exist: {}", root.display()));
        return Ok(report);
    }

    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).with_context(|| format!("read dir {}", dir.display()))? {
            let path = entry?.path();
            if path.is_dir() {
                stack.push(path);
                continue;
            }
            let file_name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default();
            let ext = path
                .extension()
                .and_then(|e| e.to_str())
                .unwrap_or_default();

            if file_name.ends_with(".compaction.log")
                || file_name.ends_with(".inner-compaction.log")
                || file_name.ends_with(".cross-compaction.log")
            {
                report.blocking_issues.push(format!(
                    "unfinished compaction log detected at '{}': start Java IoTDB cleanly to complete compaction before upgrading",
                    path.display()
                ));
                continue;
            }

            if file_name.eq_ignore_ascii_case("mtree-1.bin")
                || file_name.to_ascii_lowercase().contains("pbtree")
            {
                report.blocking_issues.push(format!(
                    "PBTree disk-mode schema file detected at '{}': switch schema_engine_mode=Memory before in-place upgrade",
                    path.display()
                ));
                continue;
            }

            match ext {
                "tsfile" => {
                    report.tsfile_count += 1;
                    if let Err(e) = TsFileSequenceReader::open(&path) {
                        report.blocking_issues.push(format!(
                            "incompatible or corrupted TsFile '{}': {e}",
                            path.display()
                        ));
                    }
                }
                "resource" => {
                    report.resource_count += 1;
                }
                "mods" | "mods2" => {
                    report.mods_count += 1;
                }
                "wal" => {
                    report.wal_count += 1;
                    if let Err(e) = iotdb_wal::read_wal_file(&path) {
                        report.warnings.push(format!(
                            "WAL '{}' could not be decoded ({e}); run FLUSH on Java IoTDB before upgrading",
                            path.display()
                        ));
                    }
                }
                "snapshot" | "redb" => {
                    report.metadata_files += 1;
                }
                _ => {
                    if matches!(
                        file_name,
                        "mlog.bin" | "tlog.txt" | "iotdb-system.properties"
                    ) {
                        report.metadata_files += 1;
                    }
                }
            }
        }
    }

    report.compatible = report.blocking_issues.is_empty();
    Ok(report)
}

/// Copies metadata files (`system/**`, `catalog.redb`, `*.snapshot`, `mlog.bin`, `tlog.txt`)
/// into `backup_dir` and writes `rollback-manifest.json`.
pub fn backup_metadata_for_rollback(
    data_dir: impl AsRef<Path>,
    backup_dir: impl AsRef<Path>,
) -> Result<RollbackManifest> {
    let src_root = data_dir.as_ref();
    let dst_root = backup_dir.as_ref();
    fs::create_dir_all(dst_root)?;

    let mut backed_up = Vec::new();
    let mut stack = vec![src_root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir)? {
            let path = entry?.path();
            if path.is_dir() {
                stack.push(path);
                continue;
            }
            let rel = path.strip_prefix(src_root)?;
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default();
            let ext = path
                .extension()
                .and_then(|e| e.to_str())
                .unwrap_or_default();
            let is_meta = rel
                .components()
                .next()
                .is_some_and(|c| c.as_os_str() == "system")
                || matches!(ext, "snapshot" | "redb")
                || matches!(name, "mlog.bin" | "tlog.txt");
            if is_meta {
                let target = dst_root.join(rel);
                if let Some(parent) = target.parent() {
                    fs::create_dir_all(parent)?;
                }
                fs::copy(&path, &target)?;
                backed_up.push(rel.to_string_lossy().replace('\\', "/"));
            }
        }
    }
    backed_up.sort();
    let manifest = RollbackManifest {
        source_data_dir: src_root.display().to_string(),
        files: backed_up,
    };
    let manifest_bytes = serde_json::to_vec_pretty(&manifest)?;
    fs::write(dst_root.join("rollback-manifest.json"), manifest_bytes)?;
    Ok(manifest)
}

/// Restores metadata files from a rollback backup directory created by [`backup_metadata_for_rollback`].
pub fn restore_metadata_from_backup(
    backup_dir: impl AsRef<Path>,
    data_dir: impl AsRef<Path>,
) -> Result<usize> {
    let bak_root = backup_dir.as_ref();
    let dst_root = data_dir.as_ref();
    let manifest_bytes = fs::read(bak_root.join("rollback-manifest.json"))?;
    let manifest: RollbackManifest = serde_json::from_slice(&manifest_bytes)?;
    let mut restored = 0usize;
    for rel in &manifest.files {
        let src: PathBuf = bak_root.join(rel);
        let dst: PathBuf = dst_root.join(rel);
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::copy(&src, &dst)?;
        restored += 1;
    }
    Ok(restored)
}
