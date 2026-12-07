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

use crate::storage_engine::StorageEngine;

/// Global memory watermark manager preventing OOM kills by enforcing a hard byte budget
/// across MemTables, query operators, and RPC frame buffers.
pub struct MemoryManager {
    max_bytes: u64,
    used_bytes: AtomicU64,
    peak_bytes: AtomicU64,
    rejected_total: AtomicU64,
}

impl MemoryManager {
    /// Creates a new `MemoryManager` with a hard ceiling of `max_bytes`.
    pub fn new(max_bytes: u64) -> Self {
        Self {
            max_bytes,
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
        self.max_bytes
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

    /// Attempts to reserve `bytes` from the global memory pool.
    /// Returns an RAII [`MemoryReservation`] that automatically releases on `Drop`,
    /// or `TSStatusCode::MppMemoryNotEnough (709)` if the budget would be exceeded.
    pub fn try_reserve(self: &Arc<Self>, bytes: u64) -> Result<MemoryReservation> {
        let mut cur = self.used_bytes.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_add(bytes);
            if next > self.max_bytes {
                self.rejected_total.fetch_add(1, Ordering::Relaxed);
                return Err(IoTDBError::status(
                    TSStatusCode::MppMemoryNotEnough,
                    format!(
                        "memory budget exceeded: requested={bytes}, used={cur}, max={}",
                        self.max_bytes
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

/// Append-only JSON-lines security audit logger (`audit.log`).
pub struct AuditLogger {
    path: PathBuf,
    file: Mutex<File>,
    events_total: AtomicU64,
    auth_failures_total: AtomicU64,
}

impl AuditLogger {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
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
        Ok(Self {
            path,
            file: Mutex::new(file),
            events_total: AtomicU64::new(0),
            auth_failures_total: AtomicU64::new(0),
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
            let mut f = self.file.lock();
            let _ = writeln!(f, "{line}");
            let _ = f.flush();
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
