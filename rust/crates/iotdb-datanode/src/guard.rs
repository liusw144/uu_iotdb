// Production runtime guards: global MemoryManager (OOM protection) and AuditLogger.

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::query_manager::QueryManager;
use crate::storage_engine::StorageEngine;

/// Default `MemoryManager` budget (2 GiB) when neither `--memory-budget-mb` nor a smaller
/// Linux container cgroup limit is active.
pub const DEFAULT_MEMORY_BUDGET_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// Parses a Linux cgroup v1/v2 memory limit file (`memory.max` or `memory.limit_in_bytes`).
///
/// Returns `None` when the cgroup is unlimited (`"max"`, `0`, or kernel sentinel `>= 2^60`).
pub fn parse_cgroup_memory_limit(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("max") {
        return None;
    }
    let val = trimmed.parse::<u64>().ok()?;
    // Linux cgroup v1 reports PAGE_ALIGN(LLONG_MAX) (~9.2e18) when unlimited.
    if val == 0 || val >= (1u64 << 60) {
        return None;
    }
    Some(val)
}

/// Detects the active Linux container cgroup memory limit (cgroup v2 `memory.max`, falling back
/// to cgroup v1 `memory.limit_in_bytes`). Returns `None` on non-Linux hosts or unlimited cgroups.
pub fn detect_cgroup_memory_limit() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        for path in [
            "/sys/fs/cgroup/memory.max",
            "/sys/fs/cgroup/memory/memory.limit_in_bytes",
        ] {
            if let Ok(contents) = fs::read_to_string(path) {
                if let Some(limit) = parse_cgroup_memory_limit(&contents) {
                    return Some(limit);
                }
            }
        }
        None
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

/// Resolves the effective `MemoryManager` byte budget from an optional explicit CLI flag
/// (`--memory-budget-mb`) and an optional detected cgroup memory ceiling.
///
/// Returns `(effective_bytes, capped_by_cgroup)`. When the user does not explicitly specify
/// `--memory-budget-mb` and a container cgroup limit is active, the budget is capped at 75%
/// of the cgroup limit (with a 32 MiB floor, never exceeding the cgroup limit itself) so the
/// node engages graceful `709` backpressure before the kernel OOM-killer fires.
pub fn resolve_effective_memory_budget_bytes(
    cli_budget_mb: Option<u64>,
    detected_cgroup_bytes: Option<u64>,
) -> (u64, bool) {
    if let Some(mb) = cli_budget_mb {
        return (mb.saturating_mul(1024 * 1024), false);
    }
    if let Some(cg) = detected_cgroup_bytes {
        let floor = 32 * 1024 * 1024;
        let cg_safe = (cg.saturating_mul(75) / 100).max(floor).min(cg);
        if cg_safe < DEFAULT_MEMORY_BUDGET_BYTES {
            return (cg_safe, true);
        }
    }
    (DEFAULT_MEMORY_BUDGET_BYTES, false)
}

/// Global memory watermark manager preventing OOM kills by enforcing a hard byte budget
/// across MemTables, query operators, and RPC frame buffers.
pub struct MemoryManager {
    max_bytes: AtomicU64,
    used_bytes: AtomicU64,
    peak_bytes: AtomicU64,
    rejected_total: AtomicU64,
}

impl MemoryManager {
    /// Creates a new `MemoryManager` with a hard ceiling of `max_bytes`.
    pub fn new(max_bytes: u64) -> Self {
        Self {
            max_bytes: AtomicU64::new(max_bytes),
            used_bytes: AtomicU64::new(0),
            peak_bytes: AtomicU64::new(0),
            rejected_total: AtomicU64::new(0),
        }
    }

    /// Default 2 GiB memory budget.
    pub fn default_budget() -> Self {
        Self::new(2 * 1024 * 1024 * 1024)
    }

    pub fn max_bytes(&self) -> u64 {
        self.max_bytes.load(Ordering::Relaxed)
    }

    /// Dynamically updates the global memory budget (used by `LOAD CONFIGURATION`).
    pub fn set_max_bytes(&self, max_bytes: u64) {
        self.max_bytes.store(max_bytes, Ordering::Release);
    }

    pub fn used_bytes(&self) -> u64 {
        self.used_bytes.load(Ordering::Relaxed)
    }

    pub fn peak_bytes(&self) -> u64 {
        self.peak_bytes.load(Ordering::Relaxed)
    }

    pub fn rejected_total(&self) -> u64 {
        self.rejected_total.load(Ordering::Relaxed)
    }

    /// Updates `peak_bytes` if an external memory consumer (such as buffered MemTables) pushes
    /// combined memory above the highest watermark seen so far.
    pub fn observe_external_watermark(&self, live_bytes: u64) {
        let mut peak = self.peak_bytes.load(Ordering::Relaxed);
        while live_bytes > peak {
            match self.peak_bytes.compare_exchange_weak(
                peak,
                live_bytes,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => peak = actual,
            }
        }
    }

    /// Attempts to reserve `bytes` from the global memory pool.
    /// Returns an RAII [`MemoryReservation`] that automatically releases on `Drop`,
    /// or `TSStatusCode::MppMemoryNotEnough (709)` if the budget would be exceeded.
    pub fn try_reserve(self: &Arc<Self>, bytes: u64) -> Result<MemoryReservation> {
        let mut cur = self.used_bytes.load(Ordering::Acquire);
        let max_bytes = self.max_bytes.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_add(bytes);
            if next > max_bytes {
                self.rejected_total.fetch_add(1, Ordering::Relaxed);
                return Err(IoTDBError::status(
                    TSStatusCode::MppMemoryNotEnough,
                    format!(
                        "memory budget exceeded: requested={bytes}, used={cur}, max={max_bytes}"
                    ),
                ));
            }
            match self.used_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    // Update peak watermark.
                    let mut peak = self.peak_bytes.load(Ordering::Relaxed);
                    while next > peak {
                        match self.peak_bytes.compare_exchange_weak(
                            peak,
                            next,
                            Ordering::Relaxed,
                            Ordering::Relaxed,
                        ) {
                            Ok(_) => break,
                            Err(actual) => peak = actual,
                        }
                    }
                    return Ok(MemoryReservation {
                        mgr: Arc::clone(self),
                        bytes,
                    });
                }
                Err(actual) => cur = actual,
            }
        }
    }
}

/// RAII memory reservation guard; releases bytes back to [`MemoryManager`] when dropped.
pub struct MemoryReservation {
    mgr: Arc<MemoryManager>,
    bytes: u64,
}

impl MemoryReservation {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        self.mgr.used_bytes.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

/// Structured security audit event persisted as JSON-lines in `audit.log`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditEvent {
    pub timestamp_ms: u64,
    pub username: String,
    pub action: String,
    pub target: String,
    pub status_code: i32,
}

/// Append-only JSON-lines security audit logger (`audit.log`) with automatic size-based rotation.
pub struct AuditLogger {
    path: PathBuf,
    max_file_bytes: u64,
    max_backups: usize,
    writer: Mutex<(File, u64)>,
    events_total: AtomicU64,
    auth_failures_total: AtomicU64,
    rotations_total: AtomicU64,
}

impl AuditLogger {
    /// Opens an `AuditLogger` with default 64 MiB max file size and 5 rotated backup files.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_rotation(path, 64 * 1024 * 1024, 5)
    }

    /// Opens an `AuditLogger` that automatically rotates `audit.log` -> `audit.log.1`..`audit.log.<max_backups>`
    /// whenever the active file size exceeds `max_file_bytes`.
    pub fn open_with_rotation(
        path: impl AsRef<Path>,
        max_file_bytes: u64,
        max_backups: usize,
    ) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("mkdir audit: {e}"),
                )
            })?;
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("open audit: {e}"),
                )
            })?;
        let cur_len = file.metadata().map(|m| m.len()).unwrap_or(0);
        Ok(Self {
            path,
            max_file_bytes: max_file_bytes.max(128),
            max_backups: max_backups.max(1),
            writer: Mutex::new((file, cur_len)),
            events_total: AtomicU64::new(0),
            auth_failures_total: AtomicU64::new(0),
            rotations_total: AtomicU64::new(0),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn events_total(&self) -> u64 {
        self.events_total.load(Ordering::Relaxed)
    }

    pub fn auth_failures_total(&self) -> u64 {
        self.auth_failures_total.load(Ordering::Relaxed)
    }

    pub fn rotations_total(&self) -> u64 {
        self.rotations_total.load(Ordering::Relaxed)
    }

    fn rotate_locked(&self, state: &mut (File, u64)) {
        let _ = state.0.flush();
        // Shift existing backups: .(N-1) -> .N ... .1 -> .2, active -> .1
        for i in (1..self.max_backups).rev() {
            let src = PathBuf::from(format!("{}.{}", self.path.display(), i));
            let dst = PathBuf::from(format!("{}.{}", self.path.display(), i + 1));
            if src.exists() {
                let _ = fs::rename(&src, &dst);
            }
        }
        let first_backup = PathBuf::from(format!("{}.1", self.path.display()));
        // On Windows, close handle before renaming by replacing with a temp/new file after rename fails?
        // Actually on Windows open file handles can still be renamed if opened with FILE_SHARE_DELETE,
        // or we copy+truncate cleanly across all OSes.
        if fs::rename(&self.path, &first_backup).is_err() {
            let _ = fs::copy(&self.path, &first_backup);
            if let Ok(fresh) = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&self.path)
            {
                state.0 = fresh;
                state.1 = 0;
                self.rotations_total.fetch_add(1, Ordering::Relaxed);
                return;
            }
        }
        if let Ok(fresh) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
        {
            state.0 = fresh;
            state.1 = 0;
            self.rotations_total.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn record(&self, username: &str, action: &str, target: &str, code: TSStatusCode) {
        self.events_total.fetch_add(1, Ordering::Relaxed);
        if matches!(
            code,
            TSStatusCode::WrongLoginPassword
                | TSStatusCode::UserNotExist
                | TSStatusCode::NoPermission
        ) {
            self.auth_failures_total.fetch_add(1, Ordering::Relaxed);
        }
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let ev = AuditEvent {
            timestamp_ms: now_ms,
            username: username.to_string(),
            action: action.to_string(),
            target: target.to_string(),
            status_code: code.code(),
        };
        if let Ok(line) = serde_json::to_string(&ev) {
            let mut guard = self.writer.lock();
            let line_bytes = line.len() as u64 + 1;
            if guard.1.saturating_add(line_bytes) > self.max_file_bytes && guard.1 > 0 {
                self.rotate_locked(&mut guard);
            }
            if writeln!(guard.0, "{line}").is_ok() {
                let _ = guard.0.flush();
                guard.1 = guard.1.saturating_add(line_bytes);
            }
        }
    }
}

/// Pluggable probe returning available disk space in bytes for a target directory.
pub trait DiskSpaceProbe: Send + Sync {
    fn free_bytes(&self, path: &Path) -> Option<u64>;
}

/// Zero-`unsafe`, cross-platform OS disk space probe (Linux/macOS/RISC-V via `df -Pk`,
/// Windows via PowerShell `Get-PSDrive`).
#[derive(Debug, Default)]
pub struct OsDiskSpaceProbe;

impl DiskSpaceProbe for OsDiskSpaceProbe {
    fn free_bytes(&self, path: &Path) -> Option<u64> {
        #[cfg(unix)]
        {
            let out = Command::new("df").arg("-Pk").arg(path).output().ok()?;
            if !out.status.success() {
                return None;
            }
            let text = String::from_utf8_lossy(&out.stdout);
            let data_line = text.lines().nth(1)?;
            // POSIX df -Pk columns: Filesystem 1024-blocks Used Available Capacity Mounted
            let avail_kb: u64 = data_line.split_whitespace().nth(3)?.parse().ok()?;
            Some(avail_kb.saturating_mul(1024))
        }
        #[cfg(windows)]
        {
            let abs = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
            let s = abs.to_string_lossy();
            let trimmed = s.strip_prefix(r"\\?\").unwrap_or(&s);
            let drive = trimmed.chars().next()?;
            if !drive.is_ascii_alphabetic() {
                return None;
            }
            let out = Command::new("powershell")
                .args([
                    "-NoProfile",
                    "-Command",
                    &format!("(Get-PSDrive -Name '{drive}').Free"),
                ])
                .output()
                .ok()?;
            if !out.status.success() {
                return None;
            }
            String::from_utf8_lossy(&out.stdout).trim().parse().ok()
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = path;
            None
        }
    }
}

/// Background disk watermark monitor that automatically engages `StorageEngine::set_read_only(true)`
/// when available disk space drops below `min_free_bytes`, and automatically recovers once space
/// rises above `min_free_bytes + 10%` (hysteresis prevents flapping).
pub struct DiskWatermarkMonitor {
    watch_dir: PathBuf,
    min_free_bytes: u64,
    recovery_bytes: u64,
    last_free_bytes: AtomicU64,
    probe: Arc<dyn DiskSpaceProbe>,
}

impl DiskWatermarkMonitor {
    pub fn new(watch_dir: impl AsRef<Path>, min_free_bytes: u64) -> Self {
        Self::with_probe(watch_dir, min_free_bytes, Arc::new(OsDiskSpaceProbe))
    }

    pub fn with_probe(
        watch_dir: impl AsRef<Path>,
        min_free_bytes: u64,
        probe: Arc<dyn DiskSpaceProbe>,
    ) -> Self {
        let hysteresis = min_free_bytes / 10;
        Self {
            watch_dir: watch_dir.as_ref().to_path_buf(),
            min_free_bytes,
            recovery_bytes: min_free_bytes.saturating_add(hysteresis),
            last_free_bytes: AtomicU64::new(0),
            probe,
        }
    }

    pub fn min_free_bytes(&self) -> u64 {
        self.min_free_bytes
    }

    pub fn last_free_bytes(&self) -> u64 {
        self.last_free_bytes.load(Ordering::Relaxed)
    }

    /// Evaluates disk space once and updates `storage`'s read-only flag accordingly.
    pub fn check_once(&self, storage: &StorageEngine) -> Option<u64> {
        let free = self.probe.free_bytes(&self.watch_dir)?;
        self.last_free_bytes.store(free, Ordering::Relaxed);
        if free < self.min_free_bytes && !storage.is_read_only() {
            warn!(
                "Disk space low on {} (free={} bytes < min={} bytes): engaging read-only protection",
                self.watch_dir.display(),
                free,
                self.min_free_bytes
            );
            storage.set_read_only(true);
        } else if storage.is_read_only() && free >= self.recovery_bytes {
            info!(
                "Disk space recovered on {} (free={} bytes >= recovery={} bytes): resuming writable mode",
                self.watch_dir.display(),
                free,
                self.recovery_bytes
            );
            storage.set_read_only(false);
        }
        Some(free)
    }

    /// Spawns a periodic background monitor task that runs until `shutdown` signals `true`.
    pub fn spawn_background_monitor(
        self: Arc<Self>,
        storage: Arc<StorageEngine>,
        interval: Duration,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            loop {
                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        let mon = Arc::clone(&self);
                        let st = Arc::clone(&storage);
                        let _ = tokio::task::spawn_blocking(move || {
                            mon.check_once(&st);
                        }).await;
                    }
                }
            }
        })
    }
}

/// Summary returned by `LOAD CONFIGURATION` hot reload of `iotdb-system.properties`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReloadConfigReport {
    pub config_path: PathBuf,
    pub updated_keys: Vec<String>,
}

/// Hot-reloads supported runtime parameters from `iotdb-system.properties` (searched in
/// `<datanode_dir>/iotdb-system.properties` then `<datanode_dir>/conf/iotdb-system.properties`)
/// without restarting the DataNode (`LOAD CONFIGURATION`).
pub fn reload_runtime_configuration(
    datanode_dir: &Path,
    storage: &StorageEngine,
    memory: &MemoryManager,
    query_manager: &QueryManager,
) -> Result<ReloadConfigReport> {
    reload_runtime_configuration_with_override(None, datanode_dir, storage, memory, query_manager)
}

/// Hot-reloads supported runtime parameters from an explicit `--config` path when provided,
/// falling back to `<datanode_dir>/iotdb-system.properties` or `<datanode_dir>/conf/iotdb-system.properties`.
pub fn reload_runtime_configuration_with_override(
    explicit_config_path: Option<&Path>,
    datanode_dir: &Path,
    storage: &StorageEngine,
    memory: &MemoryManager,
    query_manager: &QueryManager,
) -> Result<ReloadConfigReport> {
    let mut candidate_paths = Vec::with_capacity(3);
    if let Some(p) = explicit_config_path {
        candidate_paths.push(p.to_path_buf());
    }
    candidate_paths.push(datanode_dir.join("iotdb-system.properties"));
    candidate_paths.push(datanode_dir.join("conf").join("iotdb-system.properties"));
    let Some(cfg_path) = candidate_paths.into_iter().find(|p| p.exists()) else {
        return Err(IoTDBError::status(
            TSStatusCode::ConfigurationError,
            format!(
                "iotdb-system.properties not found under '{}'",
                datanode_dir.display()
            ),
        ));
    };

    let content = fs::read_to_string(&cfg_path).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::ConfigurationError,
            format!("failed to read '{}': {e}", cfg_path.display()),
        )
    })?;

    let mut updated_keys = Vec::new();
    for raw_line in content.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with('!') {
            continue;
        }
        let Some((k_raw, v_raw)) = line.split_once('=') else {
            continue;
        };
        let key = k_raw.trim().to_ascii_lowercase();
        let val = v_raw.trim();
        match key.as_str() {
            "slow_query_ms" | "slow_query_threshold" => {
                if let Ok(ms) = val.parse::<u64>() {
                    query_manager.set_slow_query_threshold(Duration::from_millis(ms));
                    updated_keys.push(format!("{key}={ms}"));
                }
            }
            "query_timeout_ms" | "query_timeout_threshold" => {
                if let Ok(ms) = val.parse::<u64>() {
                    query_manager.set_query_timeout(Duration::from_millis(ms));
                    updated_keys.push(format!("{key}={ms}"));
                }
            }
            "memtable_flush_mb" | "memtable_size_threshold_mb" => {
                if let Ok(mb) = val.parse::<u64>() {
                    storage.set_memtable_flush_threshold(mb.saturating_mul(1024 * 1024));
                    updated_keys.push(format!("{key}={mb}"));
                }
            }
            "memory_budget_mb" => {
                if let Ok(mb) = val.parse::<u64>() {
                    if mb > 0 {
                        memory.set_max_bytes(mb.saturating_mul(1024 * 1024));
                        updated_keys.push(format!("{key}={mb}"));
                    }
                }
            }
            "compaction_throughput_mb_per_sec" => {
                if let Ok(mb) = val.parse::<u64>() {
                    storage.set_compaction_throughput_bytes_per_sec(mb.saturating_mul(1024 * 1024));
                    updated_keys.push(format!("{key}={mb}"));
                }
            }
            _ => {}
        }
    }

    info!(
        path = %cfg_path.display(),
        updated = ?updated_keys,
        "Hot-reloaded runtime configuration via LOAD CONFIGURATION"
    );
    Ok(ReloadConfigReport {
        config_path: cfg_path,
        updated_keys,
    })
}
