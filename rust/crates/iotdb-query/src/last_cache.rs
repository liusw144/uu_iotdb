// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/analyze/cache/schema/lastcache/DataNodeLastCacheManager.java

use std::collections::HashMap;

use parking_lot::RwLock;
use tsfile::reader::TsValue;

/// Cached `(timestamp, value)` for a single `(database, table, device_id, measurement)`.
#[derive(Debug, Clone, PartialEq)]
pub struct LastCacheEntry {
    pub timestamp: i64,
    pub value: TsValue,
}

type CacheKey = (String, String, String, String);

/// In-memory `TableDeviceLastCache` accelerating table-model `LAST` queries.
#[derive(Debug, Default)]
pub struct TableDeviceLastCache {
    entries: RwLock<HashMap<CacheKey, LastCacheEntry>>,
}

impl TableDeviceLastCache {
    pub fn new() -> Self {
        Self::default()
    }

    /// Update the cache if `timestamp >= existing.timestamp` (or no entry exists).
    pub fn update_if_newer(
        &self,
        database: &str,
        table: &str,
        device_id: &str,
        measurement: &str,
        timestamp: i64,
        value: TsValue,
    ) {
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
    }

    /// Invalidate all entries belonging to a database (e.g. on `DROP DATABASE`).
    pub fn invalidate_database(&self, database: &str) {
        let db = database.to_ascii_lowercase();
        self.entries.write().retain(|(d, _, _, _), _| d != &db);
    }

    pub fn len(&self) -> usize {
        self.entries.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.read().is_empty()
    }
}
