// Production runtime guards: global MemoryManager (OOM protection) and AuditLogger.

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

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
