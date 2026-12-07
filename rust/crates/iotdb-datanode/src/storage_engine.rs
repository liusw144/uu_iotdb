// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/StorageEngine.java#StorageEngine

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use iotdb_common::Result;
use iotdb_storage::{DataRegion, DataRegionConfig};
use parking_lot::{Mutex, RwLock};

use crate::catalog::{normalize_ident, DatabaseMeta};

/// Standalone DataNode StorageEngine managing one [`DataRegion`] per Database.
pub struct StorageEngine {
    datanode_dir: PathBuf,
    regions: RwLock<HashMap<String, Arc<Mutex<DataRegion>>>>,
}

impl StorageEngine {
    pub fn new(datanode_dir: impl AsRef<Path>) -> Self {
        Self {
            datanode_dir: datanode_dir.as_ref().to_path_buf(),
            regions: RwLock::new(HashMap::new()),
        }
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

    /// Flush all open DataRegions to TsFiles on disk.
    pub fn flush_all(&self) -> Result<()> {
        let regions: Vec<Arc<Mutex<DataRegion>>> = self.regions.read().values().cloned().collect();
        for reg in regions {
            reg.lock().sync_flush()?;
        }
        Ok(())
    }

    /// Drop in-memory handle for a deleted database.
    pub fn drop_database_region(&self, db_name: &str) {
        let key = normalize_ident(db_name);
        self.regions.write().remove(&key);
    }
}
