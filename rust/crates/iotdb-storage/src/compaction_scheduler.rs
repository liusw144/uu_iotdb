// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/compaction/execute/utils/log/CompactionLogger.java#CompactionLogger
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/compaction/execute/utils/log/TsFileIdentifier.java#TsFileIdentifier
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/compaction/execute/task/{InnerSpaceCompactionTask,CrossSpaceCompactionTask}.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/compaction/execute/recover/CompactionRecoverTask.java#CompactionRecoverTask
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/compaction/selector/**

use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use iotdb_common::{IoTDBError, Result, TSStatusCode};

use crate::compaction::{
    CompactionPerformer, FastCompactionPerformer, ReadChunkCompactionPerformer,
};
use crate::tsfile_resource::{TsFileName, TsFileResource};

pub const INNER_COMPACTION_LOG_SUFFIX: &str = ".inner-compaction.log";
pub const CROSS_COMPACTION_LOG_SUFFIX: &str = ".cross-compaction.log";
pub const INSERTION_COMPACTION_LOG_SUFFIX: &str = ".insertion-compaction.log";

pub const STR_SOURCE_FILES: &str = "source";
pub const STR_TARGET_FILES: &str = "target";
pub const STR_DELETED_TARGET_FILES: &str = "empty";

/// Logical TsFile identifier written to `.compaction.log` (`TsFileIdentifier.java`).
/// Format: `<sequence|unsequence> <database> <regionId> <timePartitionId> <filename>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TsFileIdentifier {
    pub is_seq: bool,
    pub database: String,
    pub region_id: String,
    pub time_partition_id: String,
    pub filename: String,
}

impl TsFileIdentifier {
    pub fn from_path(path: &Path) -> Result<Self> {
        let components: Vec<String> = path
            .components()
            .filter_map(|c| c.as_os_str().to_str().map(ToString::to_string))
            .collect();
        if components.len() < 5 {
            return Err(IoTDBError::status(
                TSStatusCode::CompactionError,
                format!(
                    "tsfile path too short for TsFileIdentifier: {}",
                    path.display()
                ),
            ));
        }
        let n = components.len();
        let filename = components[n - 1].clone();
        let time_partition_id = components[n - 2].clone();
        let region_id = components[n - 3].clone();
        let database = components[n - 4].clone();
        let space = &components[n - 5];
        let is_seq = match space.as_str() {
            "sequence" => true,
            "unsequence" => false,
            other => {
                return Err(IoTDBError::status(
                    TSStatusCode::CompactionError,
                    format!("unexpected space dir '{other}' in path {}", path.display()),
                ));
            }
        };
        Ok(Self {
            is_seq,
            database,
            region_id,
            time_partition_id,
            filename,
        })
    }

    pub fn format_log_token(&self) -> String {
        let space = if self.is_seq {
            "sequence"
        } else {
            "unsequence"
        };
        format!(
            "{space} {} {} {} {}",
            self.database, self.region_id, self.time_partition_id, self.filename
        )
    }

    pub fn parse_log_tokens(tokens: &[&str]) -> Option<Self> {
        if tokens.len() != 5 {
            return None;
        }
        let is_seq = match tokens[0] {
            "sequence" => true,
            "unsequence" => false,
            _ => return None,
        };
        Some(Self {
            is_seq,
            database: tokens[1].to_string(),
            region_id: tokens[2].to_string(),
            time_partition_id: tokens[3].to_string(),
            filename: tokens[4].to_string(),
        })
    }

    pub fn resolve_path(&self, datanode_dir: &Path) -> PathBuf {
        let space = if self.is_seq {
            "sequence"
        } else {
            "unsequence"
        };
        datanode_dir
            .join("data")
            .join(space)
            .join(&self.database)
            .join(&self.region_id)
            .join(&self.time_partition_id)
            .join(&self.filename)
    }
}

/// Compaction task kind (`CompactionTaskType.java`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionTaskType {
    InnerSeq,
    InnerUnseq,
    Cross,
}

impl CompactionTaskType {
    pub const fn log_suffix(self) -> &'static str {
        match self {
            Self::InnerSeq | Self::InnerUnseq => INNER_COMPACTION_LOG_SUFFIX,
            Self::Cross => CROSS_COMPACTION_LOG_SUFFIX,
        }
    }
}

/// Parsed `.inner-compaction.log` or `.cross-compaction.log` contents.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompactionLogEntries {
    pub sources: Vec<TsFileIdentifier>,
    pub targets: Vec<TsFileIdentifier>,
    pub empty_targets: Vec<TsFileIdentifier>,
}

impl CompactionLogEntries {
    pub fn write_to_file(&self, log_path: &Path) -> Result<()> {
        if let Some(parent) = log_path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let mut content = String::new();
        for s in &self.sources {
            content.push_str(STR_SOURCE_FILES);
            content.push(' ');
            content.push_str(&s.format_log_token());
            content.push('\n');
        }
        for t in &self.targets {
            content.push_str(STR_TARGET_FILES);
            content.push(' ');
            content.push_str(&t.format_log_token());
            content.push('\n');
        }
        for e in &self.empty_targets {
            content.push_str(STR_DELETED_TARGET_FILES);
            content.push(' ');
            content.push_str(&e.format_log_token());
            content.push('\n');
        }
        let mut f = File::create(log_path)?;
        f.write_all(content.as_bytes())?;
        f.sync_data()?;
        Ok(())
    }

    pub fn read_from_file(log_path: &Path) -> Result<Self> {
        let text = fs::read_to_string(log_path)?;
        let mut out = Self::default();
        for raw_line in text.lines() {
            let line = raw_line.trim();
            if line.is_empty() {
                continue;
            }
            let tokens: Vec<&str> = line.split_whitespace().collect();
            if tokens.len() != 6 {
                continue;
            }
            let Some(ident) = TsFileIdentifier::parse_log_tokens(&tokens[1..6]) else {
                continue;
            };
            match tokens[0] {
                STR_SOURCE_FILES => out.sources.push(ident),
                STR_TARGET_FILES => out.targets.push(ident),
                STR_DELETED_TARGET_FILES => out.empty_targets.push(ident),
                _ => {}
            }
        }
        Ok(out)
    }
}

/// Optional fault-injection points for deterministic crash-recovery testing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionCrashPoint {
    /// Crash immediately after writing `.compaction.log`, before target is finalized (must rollback).
    BeforeTargetComplete,
    /// Crash after target is finalized and the first source file is deleted, before remaining sources
    /// and `.compaction.log` are removed (must roll-forward).
    AfterPartialSourceDelete,
}

/// Compaction task specification (inner-space or cross-space).
#[derive(Debug, Clone)]
pub struct CompactionTask {
    pub task_type: CompactionTaskType,
    pub seq_files: Vec<TsFileResource>,
    pub unseq_files: Vec<TsFileResource>,
    pub target_path: PathBuf,
    pub log_path: PathBuf,
}

impl CompactionTask {
    /// Executes the compaction merge and writes `.compaction.log` + target TsFile,
    /// leaving source files and `.compaction.log` intact until [`Self::cleanup_sources_and_log`]
    /// is called after the in-memory `TsFileManager` swap (eliminates concurrent reader races).
    pub fn execute_keep_sources(&self) -> Result<TsFileResource> {
        let mut log = CompactionLogEntries::default();
        for s in self.seq_files.iter().chain(self.unseq_files.iter()) {
            log.sources
                .push(TsFileIdentifier::from_path(&s.tsfile_path)?);
        }
        log.targets
            .push(TsFileIdentifier::from_path(&self.target_path)?);
        log.write_to_file(&self.log_path)?;

        let target_is_seq = self.task_type != CompactionTaskType::InnerUnseq;
        match self.task_type {
            CompactionTaskType::InnerSeq => {
                ReadChunkCompactionPerformer.perform(&self.seq_files, &[], &self.target_path, true)
            }
            CompactionTaskType::InnerUnseq | CompactionTaskType::Cross => FastCompactionPerformer
                .perform(
                    &self.seq_files,
                    &self.unseq_files,
                    &self.target_path,
                    target_is_seq,
                ),
        }
    }

    /// Removes source TsFiles (and sidecars) and the `.compaction.log` after the target TsFile
    /// has been atomically swapped into `TsFileManager`.
    pub fn cleanup_sources_and_log(&self) {
        for src in self.seq_files.iter().chain(self.unseq_files.iter()) {
            remove_tsfile_and_sidecars(&src.tsfile_path);
        }
        self.remove_compaction_log();
    }

    /// Removes only the `.compaction.log` journal (used when source TsFile deletion is handled
    /// via MVCC deferred unlink in [`crate::TsFileManager::delete_or_defer_files`]).
    pub fn remove_compaction_log(&self) {
        let _ = fs::remove_file(&self.log_path);
    }

    /// Executes the compaction task with crash-safe `.compaction.log` journaling.
    pub fn execute(&self) -> Result<TsFileResource> {
        self.execute_with_crash_point(None)
    }

    /// Executes the compaction task, optionally simulating a crash at `crash_point`.
    pub fn execute_with_crash_point(
        &self,
        crash_point: Option<CompactionCrashPoint>,
    ) -> Result<TsFileResource> {
        let mut log = CompactionLogEntries::default();
        for s in self.seq_files.iter().chain(self.unseq_files.iter()) {
            log.sources
                .push(TsFileIdentifier::from_path(&s.tsfile_path)?);
        }
        log.targets
            .push(TsFileIdentifier::from_path(&self.target_path)?);
        log.write_to_file(&self.log_path)?;

        if crash_point == Some(CompactionCrashPoint::BeforeTargetComplete) {
            // Leave a partial corrupted target file to ensure rollback cleans it up.
            if let Some(parent) = self.target_path.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::write(&self.target_path, b"TsFile\x04PARTIAL")?;
            return Err(IoTDBError::status(
                TSStatusCode::CompactionError,
                "simulated crash before target complete",
            ));
        }

        let target_is_seq = self.task_type != CompactionTaskType::InnerUnseq;
        let target_res = match self.task_type {
            CompactionTaskType::InnerSeq => ReadChunkCompactionPerformer.perform(
                &self.seq_files,
                &[],
                &self.target_path,
                true,
            )?,
            CompactionTaskType::InnerUnseq | CompactionTaskType::Cross => FastCompactionPerformer
                .perform(
                &self.seq_files,
                &self.unseq_files,
                &self.target_path,
                target_is_seq,
            )?,
        };

        // Remove source files (.tsfile, .resource, .mods2).
        let all_sources: Vec<&TsFileResource> = self
            .seq_files
            .iter()
            .chain(self.unseq_files.iter())
            .collect();
        for (idx, src) in all_sources.iter().enumerate() {
            remove_tsfile_and_sidecars(&src.tsfile_path);
            if idx == 0 && crash_point == Some(CompactionCrashPoint::AfterPartialSourceDelete) {
                return Err(IoTDBError::status(
                    TSStatusCode::CompactionError,
                    "simulated crash after partial source delete",
                ));
            }
        }

        // Compaction committed cleanly -> remove log.
        let _ = fs::remove_file(&self.log_path);
        Ok(target_res)
    }
}

fn remove_tsfile_and_sidecars(tsfile_path: &Path) {
    let _ = fs::remove_file(tsfile_path);
    let _ = fs::remove_file(format!("{}.resource", tsfile_path.to_string_lossy()));
    let _ = fs::remove_file(format!("{}.mods2", tsfile_path.to_string_lossy()));
    let _ = fs::remove_file(format!("{}.mods", tsfile_path.to_string_lossy()));
}

/// Scans all partition directories of `(database, region_id)` for leftover `.compaction.log` files
/// and recovers them atomically (rollback if all sources still exist, else roll-forward)
/// (`CompactionRecoverTask.java`).
pub fn recover_compaction_logs(
    datanode_dir: &Path,
    database: &str,
    region_id: &str,
) -> Result<usize> {
    let mut recovered_count = 0;
    for space in ["sequence", "unsequence"] {
        let region_dir = datanode_dir
            .join("data")
            .join(space)
            .join(database)
            .join(region_id);
        if !region_dir.exists() {
            continue;
        }
        for part_entry in fs::read_dir(&region_dir)? {
            let part_entry = part_entry?;
            if !part_entry.file_type()?.is_dir() {
                continue;
            }
            for entry in fs::read_dir(part_entry.path())? {
                let entry = entry?;
                let fname = entry.file_name();
                let Some(name) = fname.to_str() else {
                    continue;
                };
                if name.ends_with(INNER_COMPACTION_LOG_SUFFIX)
                    || name.ends_with(CROSS_COMPACTION_LOG_SUFFIX)
                    || name.ends_with(INSERTION_COMPACTION_LOG_SUFFIX)
                {
                    recover_single_compaction_log(datanode_dir, &entry.path())?;
                    recovered_count += 1;
                }
            }
        }
    }
    Ok(recovered_count)
}

fn recover_single_compaction_log(datanode_dir: &Path, log_path: &Path) -> Result<()> {
    let entries = CompactionLogEntries::read_from_file(log_path)?;
    let all_sources_exist = !entries.sources.is_empty()
        && entries
            .sources
            .iter()
            .all(|s| s.resolve_path(datanode_dir).exists());

    if all_sources_exist {
        // Rollback: keep all intact source files, remove partial target files.
        for t in &entries.targets {
            remove_tsfile_and_sidecars(&t.resolve_path(datanode_dir));
        }
    } else {
        // Roll-forward: target was finalized and source deletion began -> finish deleting remaining sources.
        for s in &entries.sources {
            remove_tsfile_and_sidecars(&s.resolve_path(datanode_dir));
        }
    }
    let _ = fs::remove_file(log_path);
    Ok(())
}

/// Token-bucket IO rate limiter for background compaction (`CompactionRateLimiter`).
///
/// Caps compaction write throughput (`bytes_per_sec`) so background inner/cross-space merges
/// never starve foreground write/query I/O. `bytes_per_sec == 0` disables throttling.
pub struct CompactionRateLimiter {
    bytes_per_sec: AtomicU64,
    compacted_bytes_total: AtomicU64,
    bucket: Mutex<TokenBucket>,
}

struct TokenBucket {
    tokens: f64,
    last_refill: Instant,
}

impl CompactionRateLimiter {
    /// Creates a rate limiter capped at `bytes_per_sec` (`0` = unlimited).
    pub fn new(bytes_per_sec: u64) -> Self {
        Self {
            bytes_per_sec: AtomicU64::new(bytes_per_sec),
            compacted_bytes_total: AtomicU64::new(0),
            bucket: Mutex::new(TokenBucket {
                tokens: bytes_per_sec as f64,
                last_refill: Instant::now(),
            }),
        }
    }

    pub fn unlimited() -> Self {
        Self::new(0)
    }

    pub fn set_bytes_per_sec(&self, bytes_per_sec: u64) {
        self.bytes_per_sec.store(bytes_per_sec, Ordering::Relaxed);
    }

    pub fn bytes_per_sec(&self) -> u64 {
        self.bytes_per_sec.load(Ordering::Relaxed)
    }

    pub fn compacted_bytes_total(&self) -> u64 {
        self.compacted_bytes_total.load(Ordering::Relaxed)
    }

    /// Consumes `bytes` from the token bucket, sleeping briefly if the configured compaction
    /// bandwidth budget is exceeded.
    pub fn consume(&self, bytes: u64) {
        self.compacted_bytes_total
            .fetch_add(bytes, Ordering::Relaxed);
        let rate = self.bytes_per_sec.load(Ordering::Relaxed);
        if rate == 0 || bytes == 0 {
            return;
        }
        let sleep_dur = {
            let Ok(mut b) = self.bucket.lock() else {
                return;
            };
            let now = Instant::now();
            let elapsed = now.duration_since(b.last_refill).as_secs_f64();
            b.last_refill = now;
            let rate_f = rate as f64;
            b.tokens = (b.tokens + elapsed * rate_f).min(rate_f);
            b.tokens -= bytes as f64;
            if b.tokens < 0.0 {
                let deficit = -b.tokens;
                Duration::from_secs_f64((deficit / rate_f).min(2.0))
            } else {
                Duration::ZERO
            }
        };
        if !sleep_dur.is_zero() {
            std::thread::sleep(sleep_dur);
        }
    }
}

/// Selects candidate inner-space and cross-space compaction tasks (`CompactionSelector`).
pub struct CompactionSelector;

impl CompactionSelector {
    /// Selects an inner-space compaction task if `files.len() >= min_file_num`.
    pub fn select_inner_space(
        files: &[TsFileResource],
        is_seq: bool,
        min_file_num: usize,
        max_file_num: usize,
    ) -> Option<CompactionTask> {
        if files.len() < min_file_num.max(2) {
            return None;
        }
        let selected: Vec<TsFileResource> =
            files.iter().take(max_file_num.max(2)).cloned().collect();
        let target_dir = selected[0].tsfile_path.parent()?;
        let base_name = selected
            .last()
            .and_then(|r| r.tsfile_path.file_name())
            .and_then(|n| n.to_str())
            .and_then(TsFileName::parse)
            .unwrap_or_else(|| TsFileName::new(1, 1, 0, 0));
        let target_name = TsFileName::new(
            base_name.time,
            base_name.version,
            base_name.inner_compaction_count + 1,
            base_name.cross_compaction_count,
        );
        let target_path = target_dir.join(target_name.to_tsfile_name());
        let task_type = if is_seq {
            CompactionTaskType::InnerSeq
        } else {
            CompactionTaskType::InnerUnseq
        };
        let log_path = target_dir.join(format!(
            "{}{}",
            target_name.to_tsfile_name(),
            task_type.log_suffix()
        ));
        Some(CompactionTask {
            task_type,
            seq_files: if is_seq { selected.clone() } else { vec![] },
            unseq_files: if is_seq { vec![] } else { selected },
            target_path,
            log_path,
        })
    }

    /// Selects a cross-space compaction task combining unsequence files with overlapping sequence files.
    pub fn select_cross_space(
        seq_files: &[TsFileResource],
        unseq_files: &[TsFileResource],
    ) -> Option<CompactionTask> {
        if unseq_files.is_empty() || seq_files.is_empty() {
            return None;
        }
        let unseq_min = unseq_files
            .iter()
            .map(TsFileResource::min_start_time)
            .min()
            .unwrap_or(i64::MAX);
        let unseq_max = unseq_files
            .iter()
            .map(TsFileResource::max_end_time)
            .max()
            .unwrap_or(i64::MIN);

        let overlapping_seq: Vec<TsFileResource> = seq_files
            .iter()
            .filter(|r| r.max_end_time() >= unseq_min && r.min_start_time() <= unseq_max)
            .cloned()
            .collect();
        let selected_seq = if overlapping_seq.is_empty() {
            vec![seq_files[0].clone()]
        } else {
            overlapping_seq
        };

        let target_dir = selected_seq[0].tsfile_path.parent()?;
        let base_name = selected_seq
            .last()
            .and_then(|r| r.tsfile_path.file_name())
            .and_then(|n| n.to_str())
            .and_then(TsFileName::parse)
            .unwrap_or_else(|| TsFileName::new(1, 1, 0, 0));
        let target_name = TsFileName::new(
            base_name.time,
            base_name.version,
            base_name.inner_compaction_count,
            base_name.cross_compaction_count + 1,
        );
        let target_path = target_dir.join(target_name.to_tsfile_name());
        let log_path = target_dir.join(format!(
            "{}{}",
            target_name.to_tsfile_name(),
            CompactionTaskType::Cross.log_suffix()
        ));
        Some(CompactionTask {
            task_type: CompactionTaskType::Cross,
            seq_files: selected_seq,
            unseq_files: unseq_files.to_vec(),
            target_path,
            log_path,
        })
    }
}
