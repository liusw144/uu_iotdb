// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/StorageEngine.java#StorageEngine

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use iotdb_common::{IoTDBError, PartialPath, Result, TSStatusCode};
use iotdb_storage::{
    purge_expired_tsfiles, CompactionRateLimiter, DataRegion, DataRegionConfig, TTLManager,
};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};

use crate::catalog::{normalize_ident, DatabaseMeta};
use crate::pipe_runtime::PipeEventHub;
use crate::trigger_udf_runtime::TriggerRuntime;

/// Non-blocking on-disk storage usage summary for one database (`SHOW DISK_USAGE`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiskUsageEntry {
    pub database: String,
    pub tsfile_bytes: u64,
    pub tsfile_count: usize,
    pub wal_bytes: u64,
    pub total_bytes: u64,
}

/// Persistent per-database Space Quota rule (`SET SPACE QUOTA ... ON <db>`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpaceQuotaRule {
    pub database: String,
    pub disk_size_limit_bytes: Option<u64>,
    pub device_num_limit: Option<u64>,
    pub timeseries_num_limit: Option<u64>,
}

/// Standalone DataNode StorageEngine managing one [`DataRegion`] per Database.
pub struct StorageEngine {
    datanode_dir: PathBuf,
    regions: RwLock<HashMap<String, Arc<Mutex<DataRegion>>>>,
    read_only: AtomicBool,
    ttl_manager: RwLock<TTLManager>,
    space_quotas: RwLock<BTreeMap<String, SpaceQuotaRule>>,
    compactions_total: AtomicU64,
    compaction_rate_limiter: CompactionRateLimiter,
    ttl_purged_files_total: AtomicU64,
    memtable_flush_threshold_bytes: AtomicU64,
    auto_flushes_total: AtomicU64,
    auto_flush_check_counter: AtomicU64,
    pub pipe_hub: Arc<PipeEventHub>,
    pub triggers: Arc<TriggerRuntime>,
}

impl StorageEngine {
    pub fn new(datanode_dir: impl AsRef<Path>) -> Self {
        let dir = datanode_dir.as_ref().to_path_buf();
        let quotas = load_space_quotas(&dir).unwrap_or_default();
        let triggers = TriggerRuntime::open(&dir)
            .unwrap_or_else(|_| TriggerRuntime::open(&std::env::temp_dir()).expect("trigger rt"));
        Self {
            datanode_dir: dir,
            regions: RwLock::new(HashMap::new()),
            read_only: AtomicBool::new(false),
            ttl_manager: RwLock::new(TTLManager::new()),
            space_quotas: RwLock::new(quotas),
            compactions_total: AtomicU64::new(0),
            compaction_rate_limiter: CompactionRateLimiter::unlimited(),
            ttl_purged_files_total: AtomicU64::new(0),
            memtable_flush_threshold_bytes: AtomicU64::new(256 * 1024 * 1024),
            auto_flushes_total: AtomicU64::new(0),
            auto_flush_check_counter: AtomicU64::new(0),
            pipe_hub: Arc::new(PipeEventHub::new()),
            triggers: Arc::new(triggers),
        }
    }

    /// Configures the global MemTable byte threshold above which writes trigger an automatic
    /// backpressure flush to TsFiles (`0` disables threshold-based auto-flush).
    pub fn set_memtable_flush_threshold(&self, bytes: u64) {
        self.memtable_flush_threshold_bytes
            .store(bytes, Ordering::Relaxed);
    }

    pub fn memtable_flush_threshold(&self) -> u64 {
        self.memtable_flush_threshold_bytes.load(Ordering::Relaxed)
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
        self.maybe_auto_flush_inner()
    }

    /// Throttled variant for hot write paths (Thrift / Table / REST / MQTT): only inspects the
    /// global MemTable watermark every 32nd call to keep the per-write cost negligible.
    pub fn maybe_auto_flush_throttled(&self) -> Result<bool> {
        if self
            .auto_flush_check_counter
            .fetch_add(1, Ordering::Relaxed)
            % 32
            != 0
        {
            return Ok(false);
        }
        self.maybe_auto_flush_inner()
    }

    fn maybe_auto_flush_inner(&self) -> Result<bool> {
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
            let mut inner_iter = inner_tasks.into_iter();
            while let Some(pending) = inner_iter.next() {
                let src_paths = pending.src_paths.clone();
                match pending.execute(Some(&self.compaction_rate_limiter)) {
                    Ok(done) => {
                        reg.lock().commit_compaction_result(done);
                        total += 1;
                    }
                    Err(e) => {
                        let mut g = reg.lock();
                        g.abort_compaction(&src_paths);
                        for rest in inner_iter {
                            g.abort_compaction(&rest.src_paths);
                        }
                        return Err(e);
                    }
                }
            }

            // Phase 1-3: Cross-space compaction (lock dropped during disk I/O)
            let cross_tasks = reg.lock().prepare_cross_compaction_tasks();
            let mut cross_iter = cross_tasks.into_iter();
            while let Some(pending) = cross_iter.next() {
                let src_paths = pending.src_paths.clone();
                match pending.execute(Some(&self.compaction_rate_limiter)) {
                    Ok(done) => {
                        reg.lock().commit_compaction_result(done);
                        total += 1;
                    }
                    Err(e) => {
                        let mut g = reg.lock();
                        g.abort_compaction(&src_paths);
                        for rest in cross_iter {
                            g.abort_compaction(&rest.src_paths);
                        }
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
            let flush_gate = reg.lock().flush_gate();
            let tasks = {
                let _exclusive = flush_gate.write();
                reg.lock().prepare_flush_tasks()
            };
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

    /// Lists all currently closed TsFiles across open regions (plus persisted directories) and
    /// pins them via RAII [`iotdb_storage::PinnedFilesGuard`] handles so background Compaction
    /// cannot delete them while Pipe historical transfer is streaming them.
    pub fn list_and_pin_closed_tsfiles(
        &self,
    ) -> (
        Vec<(String, PathBuf, u64)>,
        Vec<iotdb_storage::PinnedFilesGuard>,
    ) {
        let mut files = Vec::new();
        let mut seen_paths = BTreeSet::new();
        let mut guards = Vec::new();
        let regions: Vec<(String, Arc<Mutex<DataRegion>>)> = {
            let guard = self.regions.read();
            guard
                .iter()
                .map(|(k, v)| (k.clone(), Arc::clone(v)))
                .collect()
        };
        for (db_name, reg) in regions {
            let r = reg.lock();
            let mut paths = Vec::new();
            for res in r
                .tsfile_manager()
                .all_sequence_files()
                .into_iter()
                .chain(r.tsfile_manager().all_unsequence_files())
            {
                let p = res.tsfile_path.clone();
                if p.exists() && seen_paths.insert(p.clone()) {
                    if let Ok(md) = std::fs::metadata(&p) {
                        files.push((db_name.clone(), p.clone(), md.len()));
                        paths.push(p);
                    }
                }
            }
            if !paths.is_empty() {
                guards.push(r.tsfile_manager().pin_files_with_guard(paths));
            }
        }
        // Also scan on-disk sequence/unsequence directories for any closed TsFiles not yet opened.
        for sub in ["sequence", "unsequence"] {
            let base = self.datanode_dir.join("data").join(sub);
            if let Ok(db_entries) = std::fs::read_dir(&base) {
                for db_ent in db_entries.flatten() {
                    let db_path = db_ent.path();
                    if !db_path.is_dir() {
                        continue;
                    }
                    let Some(db_name) = db_ent.file_name().to_str().map(|s| s.to_string()) else {
                        continue;
                    };
                    collect_tsfiles_recursive(&db_path, &db_name, &mut seen_paths, &mut files);
                }
            }
        }
        files.sort_by(|a, b| a.1.cmp(&b.1));
        (files, guards)
    }

    // -----------------------------------------------------------------------
    // Non-Blocking `SHOW DISK_USAGE` & Per-Database Space Quota
    // -----------------------------------------------------------------------

    /// Computes per-database on-disk usage (`tsfile` + `wal`) directly from the filesystem
    /// WITHOUT acquiring any `DataRegion` mutex, preventing Compaction/Flush lock contention
    /// (fixes the upstream Apache IoTDB 2.0.12 `SHOW DISK_USAGE` lock-hang issue).
    pub fn compute_disk_usage_nonblocking(&self, pattern_opt: Option<&str>) -> Vec<DiskUsageEntry> {
        let mut db_names: BTreeSet<String> = BTreeSet::new();
        // Collect known open regions (brief read lock, immediately released).
        {
            let guard = self.regions.read();
            for k in guard.keys() {
                db_names.insert(k.clone());
            }
        }
        // Also discover persisted database directories under data/{sequence,unsequence}.
        for sub in ["sequence", "unsequence"] {
            let base = self.datanode_dir.join("data").join(sub);
            if let Ok(entries) = std::fs::read_dir(&base) {
                for entry in entries.flatten() {
                    if entry.path().is_dir() {
                        if let Some(name) = entry.file_name().to_str() {
                            db_names.insert(name.to_string());
                        }
                    }
                }
            }
        }

        let mut out = Vec::new();
        for db in db_names {
            if let Some(pat) = pattern_opt {
                if !db_matches_usage_pattern(&db, pat) {
                    continue;
                }
            }
            let (tsfile_bytes, tsfile_count, wal_bytes) =
                scan_database_disk_bytes_lockfree(&self.datanode_dir, &db);
            out.push(DiskUsageEntry {
                database: db,
                tsfile_bytes,
                tsfile_count,
                wal_bytes,
                total_bytes: tsfile_bytes.saturating_add(wal_bytes),
            });
        }
        out
    }

    /// Configures or updates a persistent per-database Space Quota rule.
    pub fn set_space_quota(&self, rule: SpaceQuotaRule) -> Result<()> {
        let mut guard = self.space_quotas.write();
        guard.insert(rule.database.clone(), rule);
        persist_space_quotas(&self.datanode_dir, &guard)
    }

    /// Removes any configured Space Quota rule for `database`.
    pub fn unset_space_quota(&self, database: &str) -> Result<()> {
        let mut guard = self.space_quotas.write();
        guard.remove(database);
        guard.remove(&normalize_ident(database));
        persist_space_quotas(&self.datanode_dir, &guard)
    }

    /// Lists all configured Space Quota rules.
    pub fn list_space_quotas(&self) -> Vec<SpaceQuotaRule> {
        self.space_quotas.read().values().cloned().collect()
    }

    /// Computes total storage bytes (lock-free disk usage + non-blocking `try_lock()` live MemTable
    /// estimate) for `database`.
    pub fn database_used_bytes_nonblocking(&self, database: &str) -> u64 {
        let (ts_bytes, _, wal_bytes) =
            scan_database_disk_bytes_lockfree(&self.datanode_dir, database);
        let mut mem_bytes = 0u64;
        let reg_opt = {
            let guard = self.regions.read();
            guard
                .get(database)
                .or_else(|| guard.get(&normalize_ident(database)))
                .cloned()
        };
        if let Some(reg) = reg_opt {
            if let Some(locked) = reg.try_lock() {
                mem_bytes = locked.memtable_bytes();
            }
        }
        ts_bytes.saturating_add(wal_bytes).saturating_add(mem_bytes)
    }

    /// Enforces per-database Space Quota (`TSStatusCode::SpaceQuotaExceeded = 1700`) before writes.
    pub fn check_database_space_quota(&self, database: &str) -> Result<()> {
        let rule_opt = {
            let guard = self.space_quotas.read();
            guard
                .get(database)
                .or_else(|| guard.get(&normalize_ident(database)))
                .cloned()
        };
        let Some(rule) = rule_opt else {
            return Ok(());
        };
        if let Some(limit) = rule.disk_size_limit_bytes {
            let used = self.database_used_bytes_nonblocking(&rule.database);
            if used >= limit {
                return Err(IoTDBError::status(
                    TSStatusCode::SpaceQuotaExceeded,
                    format!(
                        "Database '{}' exceeded disk space quota (used={} bytes >= limit={} bytes); writes rejected (read-only quota protection)",
                        rule.database, used, limit
                    ),
                ));
            }
        }
        Ok(())
    }
}

fn db_matches_usage_pattern(db: &str, pattern: &str) -> bool {
    let pat = pattern.trim();
    if pat.is_empty() || pat == "*" || pat == "**" || pat.eq_ignore_ascii_case("root.**") {
        return true;
    }
    if db.eq_ignore_ascii_case(pat) {
        return true;
    }
    if let (Ok(pat_p), Ok(db_p)) = (PartialPath::parse(pat), PartialPath::parse(db)) {
        if pat_p.match_full_path(&db_p) {
            return true;
        }
        // Prefix match: `root.sg.**` matches `root.sg`
        let stripped = pat.trim_end_matches(".**").trim_end_matches(".*");
        if db.eq_ignore_ascii_case(stripped) || db.starts_with(&format!("{stripped}.")) {
            return true;
        }
    }
    false
}

fn scan_database_disk_bytes_lockfree(datanode_dir: &Path, db: &str) -> (u64, usize, u64) {
    let mut tsfile_bytes = 0u64;
    let mut tsfile_count = 0usize;
    let mut wal_bytes = 0u64;

    for sub in ["sequence", "unsequence"] {
        let dir = datanode_dir.join("data").join(sub).join(db);
        if dir.exists() {
            walk_dir_stats(&dir, &mut tsfile_bytes, &mut tsfile_count);
        }
    }

    // Also include WAL directories matching this database if present.
    let wal_root = datanode_dir.join("wal");
    if wal_root.exists() {
        let db_wal = wal_root.join(db);
        if db_wal.exists() {
            let mut dummy = 0usize;
            walk_dir_all_bytes(&db_wal, &mut wal_bytes, &mut dummy);
        }
    }

    (tsfile_bytes, tsfile_count, wal_bytes)
}

fn walk_dir_stats(root: &Path, tsfile_bytes: &mut u64, tsfile_count: &mut usize) {
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                stack.push(p);
            } else if let Ok(meta) = entry.metadata() {
                let is_tsfile = p
                    .extension()
                    .and_then(|e| e.to_str())
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("tsfile"));
                if is_tsfile {
                    *tsfile_count += 1;
                    *tsfile_bytes = tsfile_bytes.saturating_add(meta.len());
                } else if p
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.ends_with(".tsfile.resource") || n.ends_with(".mods"))
                {
                    *tsfile_bytes = tsfile_bytes.saturating_add(meta.len());
                }
            }
        }
    }
}

fn walk_dir_all_bytes(root: &Path, total_bytes: &mut u64, file_count: &mut usize) {
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                stack.push(p);
            } else if let Ok(meta) = entry.metadata() {
                *file_count += 1;
                *total_bytes = total_bytes.saturating_add(meta.len());
            }
        }
    }
}

fn collect_tsfiles_recursive(
    root: &Path,
    db_name: &str,
    seen: &mut BTreeSet<PathBuf>,
    out: &mut Vec<(String, PathBuf, u64)>,
) {
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                stack.push(p);
            } else if p.extension().and_then(|e| e.to_str()) == Some("tsfile")
                && seen.insert(p.clone())
            {
                if let Ok(md) = entry.metadata() {
                    out.push((db_name.to_string(), p, md.len()));
                }
            }
        }
    }
}

fn space_quotas_path(datanode_dir: &Path) -> PathBuf {
    datanode_dir.join("system").join("space_quotas.json")
}

fn load_space_quotas(datanode_dir: &Path) -> Result<BTreeMap<String, SpaceQuotaRule>> {
    let p = space_quotas_path(datanode_dir);
    if !p.exists() {
        return Ok(BTreeMap::new());
    }
    let bytes = std::fs::read(&p).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::InternalServerError,
            format!("read space_quotas: {e}"),
        )
    })?;
    serde_json::from_slice(&bytes).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::MetadataError,
            format!("decode space_quotas: {e}"),
        )
    })
}

fn persist_space_quotas(
    datanode_dir: &Path,
    quotas: &BTreeMap<String, SpaceQuotaRule>,
) -> Result<()> {
    let p = space_quotas_path(datanode_dir);
    if let Some(parent) = p.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = p.with_extension("json.tmp");
    let bytes = serde_json::to_vec_pretty(quotas).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::MetadataError,
            format!("encode space_quotas: {e}"),
        )
    })?;
    std::fs::write(&tmp, &bytes)?;
    std::fs::rename(&tmp, &p)?;
    Ok(())
}
