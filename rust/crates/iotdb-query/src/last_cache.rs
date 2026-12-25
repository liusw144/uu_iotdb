// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/analyze/cache/schema/lastcache/DataNodeLastCacheManager.java

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use parking_lot::RwLock;
use tsfile::reader::TsValue;

/// Cached `(timestamp, value)` for a single `(database, table, device_id, measurement)`.
#[derive(Debug, Clone, PartialEq)]
pub struct LastCacheEntry {
    pub timestamp: i64,
    pub value: TsValue,
}

type CacheKey = (String, String, String, String);

/// In-memory `TableDeviceLastCache` accelerating table-model `LAST` queries,
/// with fine-grained per-database and per-table enable/disable switches and invalidation versioning.
#[derive(Debug)]
pub struct TableDeviceLastCache {
    entries: RwLock<HashMap<CacheKey, LastCacheEntry>>,
    global_enabled: AtomicBool,
    disabled_databases: RwLock<BTreeSet<String>>,
    disabled_tables: RwLock<BTreeSet<(String, String)>>,
    invalidation_version: AtomicU64,
}

impl Default for TableDeviceLastCache {
    fn default() -> Self {
        Self::new()
    }
}

impl TableDeviceLastCache {
    pub fn new() -> Self {
        Self {
            entries: RwLock::new(HashMap::new()),
            global_enabled: AtomicBool::new(true),
            disabled_databases: RwLock::new(BTreeSet::new()),
            disabled_tables: RwLock::new(BTreeSet::new()),
            invalidation_version: AtomicU64::new(0),
        }
    }

    pub fn set_global_enabled(&self, enabled: bool) {
        self.global_enabled.store(enabled, Ordering::Relaxed);
        if !enabled {
            self.entries.write().clear();
            self.invalidation_version.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn is_global_enabled(&self) -> bool {
        self.global_enabled.load(Ordering::Relaxed)
    }

    /// Enables or disables Last Cache for an entire database; disabling immediately invalidates
    /// all cached entries for that database.
    pub fn set_database_enabled(&self, database: &str, enabled: bool) {
        let db = database.to_ascii_lowercase();
        if enabled {
            self.disabled_databases.write().remove(&db);
        } else {
            self.disabled_databases.write().insert(db);
            self.invalidate_database(database);
        }
    }

    /// Enables or disables Last Cache for a specific `(database, table)`; disabling immediately
    /// invalidates all cached entries for that table.
    pub fn set_table_enabled(&self, database: &str, table: &str, enabled: bool) {
        let key = (database.to_ascii_lowercase(), table.to_ascii_lowercase());
        if enabled {
            self.disabled_tables.write().remove(&key);
        } else {
            self.disabled_tables.write().insert(key);
            self.invalidate_table(database, table);
        }
    }

    pub fn is_enabled_for(&self, database: &str, table: &str) -> bool {
        if !self.global_enabled.load(Ordering::Relaxed) {
            return false;
        }
        let db = database.to_ascii_lowercase();
        if self.disabled_databases.read().contains(&db) {
            return false;
        }
        let tbl = table.to_ascii_lowercase();
        !self.disabled_tables.read().contains(&(db, tbl))
    }

    /// Monotonically incremented on every invalidation event for cache coherence notifications.
    pub fn invalidation_version(&self) -> u64 {
        self.invalidation_version.load(Ordering::Relaxed)
    }

    /// Update the cache if enabled for `(database, table)` and `timestamp >= existing.timestamp`.
    pub fn update_if_newer(
        &self,
        database: &str,
        table: &str,
        device_id: &str,
        measurement: &str,
        timestamp: i64,
        value: TsValue,
    ) {
        if !self.is_enabled_for(database, table) {
            return;
        }
        let key = (
            database.to_ascii_lowercase(),
            table.to_ascii_lowercase(),
            device_id.to_string(),
            measurement.to_ascii_lowercase(),
        );
        let mut guard = self.entries.write();
        match guard.get_mut(&key) {
            Some(existing) if timestamp < existing.timestamp => {}
            Some(existing) => {
                existing.timestamp = timestamp;
                existing.value = value;
            }
            None => {
                guard.insert(key, LastCacheEntry { timestamp, value });
            }
        }
    }

    /// Lookup the cached latest `(timestamp, value)` for a `(db, table, device, measurement)`.
    pub fn get(
        &self,
        database: &str,
        table: &str,
        device_id: &str,
        measurement: &str,
    ) -> Option<LastCacheEntry> {
        if !self.is_enabled_for(database, table) {
            return None;
        }
        let key = (
            database.to_ascii_lowercase(),
            table.to_ascii_lowercase(),
            device_id.to_string(),
            measurement.to_ascii_lowercase(),
        );
        self.entries.read().get(&key).cloned()
    }

    /// Invalidate all entries belonging to a table (e.g. on `DELETE` or `DROP TABLE`).
    pub fn invalidate_table(&self, database: &str, table: &str) {
        let db = database.to_ascii_lowercase();
        let tbl = table.to_ascii_lowercase();
        self.entries
            .write()
            .retain(|(d, t, _, _), _| !(d == &db && t == &tbl));
        self.invalidation_version.fetch_add(1, Ordering::Relaxed);
    }

    /// Invalidate all entries belonging to a database (e.g. on `DROP DATABASE`).
    pub fn invalidate_database(&self, database: &str) {
        let db = database.to_ascii_lowercase();
        self.entries.write().retain(|(d, _, _, _), _| d != &db);
        self.invalidation_version.fetch_add(1, Ordering::Relaxed);
    }

    pub fn len(&self) -> usize {
        self.entries.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.read().is_empty()
    }
}
