// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/StorageEngine.java#StorageEngine

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_storage::{
    purge_expired_tsfiles, CompactionRateLimiter, DataRegion, DataRegionConfig, TTLManager,
};
use parking_lot::{Mutex, RwLock};
use tracing::{debug, info, warn};

use crate::catalog::{normalize_ident, DatabaseMeta};

/// Standalone DataNode StorageEngine managing one [`DataRegion`] per Database.
pub struct StorageEngine {
    datanode_dir: PathBuf,
    regions: RwLock<HashMap<String, Arc<Mutex<DataRegion>>>>,
    read_only: AtomicBool,
    ttl_manager: RwLock<TTLManager>,
    compactions_total: AtomicU64,
    compaction_rate_limiter: CompactionRateLimiter,
    ttl_purged_files_total: AtomicU64,
    memtable_flush_threshold_bytes: AtomicU64,
    auto_flushes_total: AtomicU64,
}

impl StorageEngine {
    pub fn new(datanode_dir: impl AsRef<Path>) -> Self {
        Self {
            datanode_dir: datanode_dir.as_ref().to_path_buf(),
            regions: RwLock::new(HashMap::new()),
            read_only: AtomicBool::new(false),
            ttl_manager: RwLock::new(TTLManager::new()),
            compactions_total: AtomicU64::new(0),
            compaction_rate_limiter: CompactionRateLimiter::unlimited(),
            ttl_purged_files_total: AtomicU64::new(0),
            memtable_flush_threshold_bytes: AtomicU64::new(256 * 1024 * 1024),
            auto_flushes_total: AtomicU64::new(0),
        }
    }

    /// Configures the global MemTable byte threshold above which writes trigger an automatic
    /// backpressure flush to TsFiles (`0` disables threshold-based auto-flush).
    pub fn set_memtable_flush_threshold(&self, bytes: u64) {
        self.memtable_flush_threshold_bytes
            .store(bytes, Ordering::Relaxed);
    }

    pub fn auto_flushes_total(&self) -> u64 {
        self.auto_flushes_total.load(Ordering::Relaxed)
    }

    /// Total estimated bytes currently buffered across all open DataRegion MemTables.
    pub fn total_memtable_bytes(&self) -> u64 {
        let regions: Vec<Arc<Mutex<DataRegion>>> = self.regions.read().values().cloned().collect();
        regions.iter().map(|r| r.lock().memtable_bytes()).sum()
    }

    /// Checks whether active MemTable memory exceeds the configured watermark and, if so,
    /// synchronously flushes dirty regions to TsFiles (applying natural write backpressure).
    pub fn maybe_auto_flush(&self) -> Result<bool> {
        let threshold = self.memtable_flush_threshold_bytes.load(Ordering::Relaxed);
        if threshold == 0 {
            return Ok(false);
        }
        let used = self.total_memtable_bytes();
        if used < threshold {
            return Ok(false);
        }
        info!(
            "MemTable watermark reached (used={used} bytes >= threshold={threshold} bytes): triggering backpressure flush"
        );
        self.flush_all()?;
        self.auto_flushes_total.fetch_add(1, Ordering::Relaxed);
        Ok(true)
    }

    /// Configures a TTL rule (in milliseconds) for a database/path pattern (e.g. `root.sg.**`).
    pub fn set_ttl(&self, pattern: impl Into<String>, ttl_ms: i64) {
        self.ttl_manager.write().set_ttl(pattern, ttl_ms);
    }

    pub fn compactions_total(&self) -> u64 {
        self.compactions_total.load(Ordering::Relaxed)
    }

    pub fn ttl_purged_files_total(&self) -> u64 {
        self.ttl_purged_files_total.load(Ordering::Relaxed)
    }

    /// Total TsFiles currently managed across all open DataRegions.
    pub fn total_tsfiles(&self) -> usize {
        let regions: Vec<Arc<Mutex<DataRegion>>> = self.regions.read().values().cloned().collect();
        regions
            .iter()
            .map(|r| r.lock().tsfile_manager().total_file_count())
            .sum()
    }

    /// Configures maximum background compaction IO throughput in bytes/sec (`0` = unlimited).
    pub fn set_compaction_throughput_bytes_per_sec(&self, bytes_per_sec: u64) {
        self.compaction_rate_limiter
            .set_bytes_per_sec(bytes_per_sec);
    }

    pub fn compacted_bytes_total(&self) -> u64 {
        self.compaction_rate_limiter.compacted_bytes_total()
    }

    /// Runs one inner-space AND cross-space compaction pass across all open DataRegions
    /// using 3-phase lock-free decoupled execution: pins candidate files briefly under the region
    /// lock, performs heavy TsFile merge/compression/IO completely unlocked so foreground writes
    /// and reads suffer zero P99 blocking, then commits the merged TsFile and releases pins.
    pub fn compact_all(&self, min_file_num: usize, max_file_num: usize) -> Result<usize> {
        let regions: Vec<Arc<Mutex<DataRegion>>> = self.regions.read().values().cloned().collect();
        let mut total = 0usize;
        for reg in regions {
            // Phase 1-3: Inner-space compaction (lock dropped during disk I/O)
            let inner_tasks = reg
                .lock()
                .prepare_inner_compaction_tasks(min_file_num, max_file_num);
            for pending in inner_tasks {
                let src_paths = pending.src_paths.clone();
                match pending.execute(Some(&self.compaction_rate_limiter)) {
                    Ok(done) => {
                        reg.lock().commit_compaction_result(done);
                        total += 1;
                    }
                    Err(e) => {
                        reg.lock().abort_compaction(&src_paths);
                        return Err(e);
                    }
                }
            }

            // Phase 1-3: Cross-space compaction (lock dropped during disk I/O)
            let cross_tasks = reg.lock().prepare_cross_compaction_tasks();
            for pending in cross_tasks {
                let src_paths = pending.src_paths.clone();
                match pending.execute(Some(&self.compaction_rate_limiter)) {
                    Ok(done) => {
                        reg.lock().commit_compaction_result(done);
                        total += 1;
                    }
                    Err(e) => {
                        reg.lock().abort_compaction(&src_paths);
                        return Err(e);
                    }
                }
            }
        }
        if total > 0 {
            self.compactions_total
                .fetch_add(total as u64, Ordering::Relaxed);
        }
        Ok(total)
    }

    /// Purges expired TsFiles across all open DataRegions according to configured TTL rules.
    pub fn purge_expired_all(&self, now_ms: i64) -> Result<usize> {
        let entries: Vec<(String, Arc<Mutex<DataRegion>>)> = self
            .regions
            .read()
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();
        let mut purged = 0usize;
        for (db, reg) in entries {
            let ttl_ms = self.ttl_manager.read().get_ttl_for_device(&db);
            if let Some(lower_bound) = TTLManager::ttl_lower_bound(now_ms, ttl_ms) {
                let mut guard = reg.lock();
                guard.set_ttl_lower_bound(Some(lower_bound));
                purged += purge_expired_tsfiles(&mut guard, lower_bound)?;
            }
        }
        if purged > 0 {
            self.ttl_purged_files_total
                .fetch_add(purged as u64, Ordering::Relaxed);
        }
        Ok(purged)
    }

    /// Spawns a periodic background maintenance worker executing inner-space Compaction
    /// and TTL-based TsFile expiration cleanup until `shutdown` resolves.
    pub fn spawn_background_maintenance(
        self: Arc<Self>,
        interval: Duration,
        min_compact_files: usize,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        let st = Arc::clone(&self);
                        let _ = tokio::task::spawn_blocking(move || {
                            match st.compact_all(min_compact_files, 16) {
                                Ok(n) if n > 0 => info!("background compaction completed {n} task(s)"),
                                Ok(_) => {}
                                Err(e) => warn!("background compaction error: {e}"),
                            }
                            let now_ms = SystemTime::now()
                                .duration_since(UNIX_EPOCH)
                                .map(|d| d.as_millis() as i64)
                                .unwrap_or(0);
                            match st.purge_expired_all(now_ms) {
                                Ok(n) if n > 0 => info!("background TTL purge removed {n} expired TsFile(s)"),
                                Ok(_) => {}
                                Err(e) => warn!("background TTL purge error: {e}"),
                            }
                        }).await;
                    }
                }
            }
        })
    }

    /// Toggles system read-only protection (`TSStatusCode::SystemReadOnly = 600`).
    pub fn set_read_only(&self, read_only: bool) {
        self.read_only.store(read_only, Ordering::SeqCst);
    }

    pub fn is_read_only(&self) -> bool {
        self.read_only.load(Ordering::SeqCst)
    }

    /// Rejects writes with `TSStatusCode::SystemReadOnly (600)` when the engine is in read-only mode.
    pub fn check_writable(&self) -> Result<()> {
        if self.is_read_only() {
            return Err(IoTDBError::status(
                TSStatusCode::SystemReadOnly,
                "system is in read-only mode (disk watermark or admin lock)",
            ));
        }
        Ok(())
    }

    /// Spawns a periodic background async flusher that persists active MemTables to TsFiles.
    pub fn spawn_background_flusher(
        self: Arc<Self>,
        interval: Duration,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.tick().await; // skip immediate first tick
            loop {
                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        let st = Arc::clone(&self);
                        let _ = tokio::task::spawn_blocking(move || {
                            if let Err(e) = st.flush_all() {
                                warn!("background flush error: {e}");
                            } else {
                                debug!("background flush cycle completed");
                            }
                        }).await;
                    }
                }
            }
        })
    }

    pub fn datanode_dir(&self) -> &Path {
        &self.datanode_dir
    }

    /// Returns the `DataRegion` for `db`, opening or creating it on demand.
    pub fn get_or_open_region(&self, db: &DatabaseMeta) -> Result<Arc<Mutex<DataRegion>>> {
        let key = normalize_ident(&db.name);
        if let Some(existing) = self.regions.read().get(&key) {
            return Ok(Arc::clone(existing));
        }

        let mut guard = self.regions.write();
        if let Some(existing) = guard.get(&key) {
            return Ok(Arc::clone(existing));
        }

        let mut cfg =
            DataRegionConfig::new(&self.datanode_dir, &key, db.data_region_id.to_string());
        cfg.time_partition_interval = db.time_partition_interval_ms;
        let region = Arc::new(Mutex::new(DataRegion::open(cfg)?));
        guard.insert(key, Arc::clone(&region));
        Ok(region)
    }

    /// Returns the `DataRegion` for a tree-model database (e.g. `root.sg`), opening it on demand.
    pub fn get_or_open_tree_region(&self, db_name: &str) -> Result<Arc<Mutex<DataRegion>>> {
        let key = db_name.to_string();
        if let Some(existing) = self.regions.read().get(&key) {
            return Ok(Arc::clone(existing));
        }
        let mut guard = self.regions.write();
        if let Some(existing) = guard.get(&key) {
            return Ok(Arc::clone(existing));
        }
        let cfg = DataRegionConfig::new(&self.datanode_dir, &key, "0");
        let region = Arc::new(Mutex::new(DataRegion::open(cfg)?));
        guard.insert(key, Arc::clone(&region));
        Ok(region)
    }

    /// Flush all open DataRegions to TsFiles on disk using 3-phase decoupled flush:
    /// detaches immutable MemTables briefly under the region lock, performs heavy TsFile encoding
    /// and disk I/O completely unlocked so foreground writes/reads proceed concurrently, then
    /// commits the sealed TsFile resources.
    pub fn flush_all(&self) -> Result<()> {
        let regions: Vec<Arc<Mutex<DataRegion>>> = self.regions.read().values().cloned().collect();
        for reg in regions {
            let tasks = reg.lock().prepare_flush_tasks();
            for task in tasks {
                let done = task.execute()?;
                reg.lock().commit_flush_result(done)?;
            }
        }
        Ok(())
    }

    /// Drop in-memory handle for a deleted database.
    pub fn drop_database_region(&self, db_name: &str) {
        let key = normalize_ident(db_name);
        self.regions.write().remove(&key);
    }

    /// Drops a cached `DataRegion` handle by exact key (both Tree `root.<db>` and normalized Table
    /// keys) so the next access reloads TsFiles freshly from disk (e.g. after snapshot restore).
    pub fn invalidate_region_handle(&self, db_key: &str) {
        let mut guard = self.regions.write();
        guard.remove(db_key);
        guard.remove(&normalize_ident(db_key));
    }
}
