// Ported from: iotdb-core/datanode/src/main/java/org/apache/iotdb/db/schemaengine/schemaregion/logfile/SchemaLogWriter.java
// Ported from: iotdb-core/datanode/src/main/java/org/apache/iotdb/db/schemaengine/schemaregion/impl/SchemaRegionMemoryImpl.java

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Read, Write};
use std::path::{Path, PathBuf};

use iotdb_common::{IoTDBError, PartialPath, Result, TSStatusCode};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use super::mtree::{
    match_pattern_nodes, AlterTimeseriesOp, DeviceSchemaInfo, MTree, MeasurementInfo,
    MeasurementSpec, TagFilter, TimeseriesSchemaInfo,
};
use super::tag::TagManager;
use super::template::TemplateManager;

/// Persistent Tree-model Logical View definition mapping `view_path -> source_path`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogicalViewDef {
    pub view_path: String,
    pub source_path: String,
}

const MLOG_MAGIC: &[u8; 4] = b"MLOG";
const SNAPSHOT_MAGIC: &[u8; 4] = b"MTRE";
const FORMAT_VERSION: u8 = 1;

/// Append-only schema log entry persisted in `mlog.bin`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SchemaRegionLogEntry {
    CreateDatabase {
        path: String,
        ttl: Option<i64>,
    },
    DeleteDatabase {
        pattern: String,
    },
    CreateTimeseries {
        path: String,
        spec: MeasurementSpec,
        tag_offset: i64,
    },
    CreateAlignedTimeseries {
        device_path: String,
        specs: Vec<(MeasurementSpec, i64)>,
    },
    DeleteTimeseries {
        pattern: String,
    },
    AlterTimeseries {
        path: String,
        op: AlterTimeseriesOp,
        tag_offset: i64,
    },
}

/// Append-only writer/reader for `mlog.bin`.
pub struct SchemaLogFile {
    path: PathBuf,
    file: File,
}

impl SchemaLogFile {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|e| {
                IoTDBError::status(TSStatusCode::InternalServerError, format!("mkdir: {e}"))
            })?;
        }
        let existed = path.exists() && fs::metadata(&path).map(|m| m.len() > 0).unwrap_or(false);
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("open mlog {}: {e}", path.display()),
                )
            })?;
        if !existed {
            file.write_all(MLOG_MAGIC).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("write mlog hdr: {e}"),
                )
            })?;
            file.write_all(&[FORMAT_VERSION]).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("write mlog ver: {e}"),
                )
            })?;
            file.flush().map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("flush mlog: {e}"),
                )
            })?;
        }
        Ok(Self { path, file })
    }

    pub fn append(&mut self, entry: &SchemaRegionLogEntry) -> Result<()> {
        let payload = serde_json::to_vec(entry).map_err(|e| {
            IoTDBError::status(TSStatusCode::MetadataError, format!("encode mlog: {e}"))
        })?;
        self.file
            .write_all(&(payload.len() as u32).to_be_bytes())
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("write mlog len: {e}"),
                )
            })?;
        self.file.write_all(&payload).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("write mlog body: {e}"),
            )
        })?;
        self.file.flush().map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("flush mlog: {e}"),
            )
        })?;
        self.file.sync_data().map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("fsync mlog: {e}"),
            )
        })?;
        Ok(())
    }

    pub fn read_all(path: impl AsRef<Path>) -> Result<Vec<SchemaRegionLogEntry>> {
        let path = path.as_ref();
        if !path.exists() {
            return Ok(Vec::new());
        }
        let file = File::open(path).map_err(|e| {
            IoTDBError::status(TSStatusCode::InternalServerError, format!("open mlog: {e}"))
        })?;
        let mut reader = BufReader::new(file);
        let mut hdr = [0u8; 5];
        if reader.read_exact(&mut hdr).is_err() {
            return Ok(Vec::new());
        }
        if &hdr[..4] != MLOG_MAGIC || hdr[4] != FORMAT_VERSION {
            return Err(IoTDBError::status(
                TSStatusCode::MetadataError,
                format!("invalid mlog header in {}", path.display()),
            ));
        }

        let mut entries = Vec::new();
        let mut len_buf = [0u8; 4];
        while reader.read_exact(&mut len_buf).is_ok() {
            let len = u32::from_be_bytes(len_buf) as usize;
            let mut body = vec![0u8; len];
            if reader.read_exact(&mut body).is_err() {
                // Truncated tail record on crash: stop replay cleanly.
                break;
            }
            let entry: SchemaRegionLogEntry = serde_json::from_slice(&body).map_err(|e| {
                IoTDBError::status(TSStatusCode::MetadataError, format!("decode mlog: {e}"))
            })?;
            entries.push(entry);
        }
        Ok(entries)
    }

    /// Truncates `mlog.bin` after a successful snapshot.
    pub fn reset(&mut self) -> Result<()> {
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&self.path)
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("reset mlog: {e}"),
                )
            })?;
        file.write_all(MLOG_MAGIC).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("write mlog hdr: {e}"),
            )
        })?;
        file.write_all(&[FORMAT_VERSION]).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("write mlog ver: {e}"),
            )
        })?;
        file.sync_data().map_err(|e| {
            IoTDBError::status(TSStatusCode::InternalServerError, format!("sync mlog: {e}"))
        })?;
        self.file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&self.path)
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("reopen mlog: {e}"),
                )
            })?;
        Ok(())
    }
}

/// Thread-safe tree-model `SchemaRegion` combining `MTree`, `TagManager` (`tlog.txt`),
/// `SchemaLogFile` (`mlog.bin`), atomic `mtree-1.snapshot` checkpoints,
/// `TemplateManager` (`templates.snapshot`), and Tree `LogicalViewDef`s (`views.snapshot`).
pub struct SchemaRegion {
    dir: Option<PathBuf>,
    inner: RwLock<SchemaRegionInner>,
    templates: TemplateManager,
    logical_views: RwLock<BTreeMap<String, LogicalViewDef>>,
}

struct SchemaRegionInner {
    mtree: MTree,
    tags: TagManager,
    mlog: Option<SchemaLogFile>,
}

impl SchemaRegion {
    /// Creates an ephemeral in-memory `SchemaRegion` (for tests or lightweight embedded use).
    pub fn new_in_memory() -> Self {
        Self {
            dir: None,
            inner: RwLock::new(SchemaRegionInner {
                mtree: MTree::new(),
                tags: TagManager::new_in_memory(),
                mlog: None,
            }),
            templates: TemplateManager::new_in_memory(),
            logical_views: RwLock::new(BTreeMap::new()),
        }
    }

    /// Opens or recovers a persistent `SchemaRegion` from `dir`
    /// (`mtree-1.snapshot` + `tlog.txt` + `mlog.bin` + `templates.snapshot` + `views.snapshot`).
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir).map_err(|e| {
            IoTDBError::status(TSStatusCode::InternalServerError, format!("mkdir: {e}"))
        })?;

        let snapshot_path = dir.join("mtree-1.snapshot");
        let mlog_path = dir.join("mlog.bin");

        let mut mtree = if snapshot_path.exists() {
            load_snapshot(&snapshot_path)?
        } else {
            MTree::new()
        };
        let mut tags = TagManager::open(&dir)?;

        // Rebuild inverted tag index from snapshot measurements without rewriting tlog.txt.
        for (full_path, info) in mtree.all_measurements() {
            if !info.tags.is_empty() {
                tags.index_only(&full_path, &info.tags);
            } else if info.tag_offset >= 0 {
                let (t, _) = tags.read_from_tlog(info.tag_offset)?;
                if !t.is_empty() {
                    tags.index_only(&full_path, &t);
                }
            }
        }

        // Replay trailing mlog.bin entries.
        let entries = SchemaLogFile::read_all(&mlog_path)?;
        for entry in entries {
            apply_log_entry(&mut mtree, &mut tags, entry)?;
        }

        let mlog = SchemaLogFile::open(&mlog_path)?;
        let templates = TemplateManager::open(&dir)?;
        let views_path = dir.join("views.snapshot");
        let logical_views: BTreeMap<String, LogicalViewDef> = if views_path.exists() {
            let bytes = fs::read(&views_path).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("read views: {e}"),
                )
            })?;
            serde_json::from_slice(&bytes).map_err(|e| {
                IoTDBError::status(TSStatusCode::MetadataError, format!("decode views: {e}"))
            })?
        } else {
            BTreeMap::new()
        };
        Ok(Self {
            dir: Some(dir),
            inner: RwLock::new(SchemaRegionInner {
                mtree,
                tags,
                mlog: Some(mlog),
            }),
            templates,
            logical_views: RwLock::new(logical_views),
        })
    }

    /// Returns the persistent [`TemplateManager`] attached to this `SchemaRegion`.
    pub fn templates(&self) -> &TemplateManager {
        &self.templates
    }

    /// Automatically activates a mounted schema template on `device_path` if one is set on or above
    /// `device_path` and not yet activated. Returns the activated template name if newly activated.
    pub fn auto_activate_template_if_mounted(
        &self,
        device_path: &PartialPath,
    ) -> Result<Option<String>> {
        if self.templates.is_activated(device_path)
            || !self.templates.has_mounted_template_for(device_path)
        {
            return Ok(None);
        }
        let name = self.templates.activate_template(device_path, self)?;
        Ok(Some(name))
    }

    fn persist_views_locked(&self, views: &BTreeMap<String, LogicalViewDef>) -> Result<()> {
        let Some(ref dir) = self.dir else {
            return Ok(());
        };
        let snap = dir.join("views.snapshot");
        let tmp = dir.join("views.snapshot.tmp");
        let bytes = serde_json::to_vec(views).map_err(|e| {
            IoTDBError::status(TSStatusCode::MetadataError, format!("encode views: {e}"))
        })?;
        fs::write(&tmp, &bytes).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("write views: {e}"),
            )
        })?;
        fs::rename(&tmp, &snap).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("rename views: {e}"),
            )
        })?;
        Ok(())
    }

    /// `CREATE [LOGICAL] VIEW <view_path> AS <source_path>`
    pub fn create_logical_view(
        &self,
        view_path: &PartialPath,
        source_path: &PartialPath,
    ) -> Result<()> {
        let view_str = view_path.to_string();
        let src_str = source_path.to_string();
        if view_path.nodes().len() < 3 || view_path.nodes()[0] != "root" {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalPath,
                format!("illegal logical view path '{view_str}'"),
            ));
        }
        // Reject conflict with an existing physical timeseries.
        if let Some(dev) = view_path.device_path() {
            if self
                .get_measurement(&dev, view_path.measurement())
                .is_some()
            {
                return Err(IoTDBError::status(
                    TSStatusCode::TimeseriesAlreadyExist,
                    format!("physical timeseries '{view_str}' already exists"),
                ));
            }
        }
        let mut guard = self.logical_views.write();
        if guard.contains_key(&view_str) {
            return Err(IoTDBError::status(
                TSStatusCode::TimeseriesAlreadyExist,
                format!("logical view '{view_str}' already exists"),
            ));
        }
        guard.insert(
            view_str.clone(),
            LogicalViewDef {
                view_path: view_str,
                source_path: src_str,
            },
        );
        self.persist_views_locked(&guard)?;
        Ok(())
    }

    /// `ALTER [LOGICAL] VIEW <view_path> AS <new_source_path>`
    pub fn alter_logical_view(
        &self,
        view_path: &PartialPath,
        new_source_path: &PartialPath,
    ) -> Result<()> {
        let view_str = view_path.to_string();
        let mut guard = self.logical_views.write();
        let Some(def) = guard.get_mut(&view_str) else {
            return Err(IoTDBError::status(
                TSStatusCode::PathNotExist,
                format!("logical view '{view_str}' does not exist"),
            ));
        };
        def.source_path = new_source_path.to_string();
        self.persist_views_locked(&guard)?;
        Ok(())
    }

    /// `DROP / DELETE [LOGICAL] VIEW <pattern>`
    pub fn drop_logical_view(&self, pattern: &PartialPath) -> Result<usize> {
        let mut guard = self.logical_views.write();
        let mut to_remove = Vec::new();
        for view_str in guard.keys() {
            let vp = PartialPath::parse(view_str)?;
            if match_pattern_nodes(pattern.nodes(), vp.nodes(), false) {
                to_remove.push(view_str.clone());
            }
        }
        if to_remove.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::PathNotExist,
                format!("no logical view matches '{pattern}'"),
            ));
        }
        for k in &to_remove {
            guard.remove(k);
        }
        self.persist_views_locked(&guard)?;
        Ok(to_remove.len())
    }

    /// `SHOW [LOGICAL] VIEW [<pattern>]`
    pub fn show_logical_views(&self, pattern: &PartialPath) -> Result<Vec<LogicalViewDef>> {
        let guard = self.logical_views.read();
        let mut out = Vec::new();
        for def in guard.values() {
            let vp = PartialPath::parse(&def.view_path)?;
            if match_pattern_nodes(pattern.nodes(), vp.nodes(), false) {
                out.push(def.clone());
            }
        }
        Ok(out)
    }

    /// Look up an exact logical view by full path.
    pub fn get_logical_view(&self, view_path: &str) -> Option<LogicalViewDef> {
        self.logical_views.read().get(view_path).cloned()
    }

    pub fn create_database(&self, db_path: &PartialPath, ttl: Option<i64>) -> Result<()> {
        let mut guard = self.inner.write();
        guard.mtree.create_database(db_path, ttl)?;
        if let Some(mlog) = guard.mlog.as_mut() {
            mlog.append(&SchemaRegionLogEntry::CreateDatabase {
                path: db_path.to_string(),
                ttl,
            })?;
        }
        Ok(())
    }

    pub fn delete_databases(&self, pattern: &PartialPath) -> Result<Vec<String>> {
        let mut guard = self.inner.write();
        // Collect measurements under matching databases to clean tag index.
        let dbs = guard.mtree.list_databases(pattern);
        for db in &dbs {
            let sub = PartialPath::parse(&format!("{db}.**"))?;
            if let Ok(series) = guard.mtree.match_timeseries(&sub, false, None) {
                for s in series {
                    guard.tags.remove_from_index(&s.full_path, &s.tags);
                }
            }
        }
        let deleted = guard.mtree.delete_databases(pattern)?;
        if let Some(mlog) = guard.mlog.as_mut() {
            mlog.append(&SchemaRegionLogEntry::DeleteDatabase {
                pattern: pattern.to_string(),
            })?;
        }
        Ok(deleted)
    }

    pub fn list_databases(&self, pattern: &PartialPath) -> Vec<String> {
        self.inner.read().mtree.list_databases(pattern)
    }

    pub fn find_database_for_path(&self, path: &PartialPath) -> Option<String> {
        self.inner.read().mtree.find_database_for_path(path)
    }

    pub fn create_timeseries(&self, full_path: &PartialPath, spec: MeasurementSpec) -> Result<()> {
        let mut guard = self.inner.write();
        let tag_offset = guard.tags.add_tags_and_attributes(
            &full_path.to_string(),
            &spec.tags,
            &spec.attributes,
        )?;
        if let Err(e) = guard
            .mtree
            .create_timeseries(full_path, spec.clone(), tag_offset)
        {
            guard
                .tags
                .remove_from_index(&full_path.to_string(), &spec.tags);
            return Err(e);
        }
        if let Some(mlog) = guard.mlog.as_mut() {
            mlog.append(&SchemaRegionLogEntry::CreateTimeseries {
                path: full_path.to_string(),
                spec,
                tag_offset,
            })?;
        }
        Ok(())
    }

    pub fn create_aligned_timeseries(
        &self,
        device_path: &PartialPath,
        specs: Vec<MeasurementSpec>,
    ) -> Result<()> {
        let mut guard = self.inner.write();
        let mut pairs = Vec::with_capacity(specs.len());
        for spec in specs {
            let full_path = format!("{device_path}.{}", spec.name);
            let offset =
                guard
                    .tags
                    .add_tags_and_attributes(&full_path, &spec.tags, &spec.attributes)?;
            pairs.push((spec, offset));
        }
        if let Err(e) = guard
            .mtree
            .create_aligned_timeseries(device_path, pairs.clone())
        {
            for (spec, _) in &pairs {
                let full_path = format!("{device_path}.{}", spec.name);
                guard.tags.remove_from_index(&full_path, &spec.tags);
            }
            return Err(e);
        }
        if let Some(mlog) = guard.mlog.as_mut() {
            mlog.append(&SchemaRegionLogEntry::CreateAlignedTimeseries {
                device_path: device_path.to_string(),
                specs: pairs,
            })?;
        }
        Ok(())
    }

    pub fn delete_timeseries(&self, pattern: &PartialPath) -> Result<Vec<String>> {
        let mut guard = self.inner.write();
        let deleted = guard.mtree.delete_timeseries(pattern)?;
        let mut paths = Vec::with_capacity(deleted.len());
        for (path, tags) in deleted {
            guard.tags.remove_from_index(&path, &tags);
            paths.push(path);
        }
        if let Some(mlog) = guard.mlog.as_mut() {
            mlog.append(&SchemaRegionLogEntry::DeleteTimeseries {
                pattern: pattern.to_string(),
            })?;
        }
        Ok(paths)
    }

    pub fn alter_timeseries(&self, full_path: &PartialPath, op: AlterTimeseriesOp) -> Result<()> {
        let mut guard = self.inner.write();
        let (old_tags, updated) = guard.mtree.alter_timeseries(full_path, &op)?;
        let new_offset = guard.tags.update_tags_and_attributes(
            &full_path.to_string(),
            &old_tags,
            &updated.tags,
            &updated.attributes,
            updated.tag_offset,
        )?;
        if new_offset != updated.tag_offset {
            guard.mtree.set_tag_offset(full_path, new_offset)?;
        }
        if let Some(mlog) = guard.mlog.as_mut() {
            mlog.append(&SchemaRegionLogEntry::AlterTimeseries {
                path: full_path.to_string(),
                op,
                tag_offset: new_offset,
            })?;
        }
        Ok(())
    }

    pub fn get_measurement(
        &self,
        device_path: &PartialPath,
        measurement_or_alias: &str,
    ) -> Option<(MeasurementInfo, bool)> {
        self.inner
            .read()
            .mtree
            .get_measurement(device_path, measurement_or_alias)
            .map(|(info, aligned)| (info.clone(), aligned))
    }

    pub fn is_device_aligned(&self, device_path: &PartialPath) -> Option<bool> {
        self.inner.read().mtree.is_device_aligned(device_path)
    }

    pub fn show_timeseries(
        &self,
        pattern: &PartialPath,
        is_prefix_match: bool,
        tag_filter: Option<&TagFilter>,
    ) -> Result<Vec<TimeseriesSchemaInfo>> {
        self.inner
            .read()
            .mtree
            .match_timeseries(pattern, is_prefix_match, tag_filter)
    }

    pub fn count_timeseries(
        &self,
        pattern: &PartialPath,
        is_prefix_match: bool,
        tag_filter: Option<&TagFilter>,
    ) -> Result<usize> {
        Ok(self
            .show_timeseries(pattern, is_prefix_match, tag_filter)?
            .len())
    }

    pub fn show_devices(
        &self,
        pattern: &PartialPath,
        is_prefix_match: bool,
    ) -> Result<Vec<DeviceSchemaInfo>> {
        self.inner
            .read()
            .mtree
            .match_devices(pattern, is_prefix_match)
    }

    pub fn count_devices(&self, pattern: &PartialPath, is_prefix_match: bool) -> Result<usize> {
        Ok(self.show_devices(pattern, is_prefix_match)?.len())
    }

    pub fn count_nodes_at_level(&self, pattern: &PartialPath, level: usize) -> Result<usize> {
        self.inner.read().mtree.count_nodes_at_level(pattern, level)
    }

    /// Queries full timeseries paths directly from the tag inverted index.
    pub fn query_paths_by_tag(&self, filter: &TagFilter) -> Vec<String> {
        let guard = self.inner.read();
        let set = match filter {
            TagFilter::Equals { key, value } => guard.tags.query_by_tag_eq(key, value),
            TagFilter::Contains { key, substring } => {
                guard.tags.query_by_tag_contains(key, substring)
            }
        };
        set.into_iter().collect()
    }

    /// Takes an atomic `mtree-1.snapshot` checkpoint and resets `mlog.bin`.
    pub fn snapshot(&self) -> Result<()> {
        let Some(dir) = &self.dir else {
            return Ok(());
        };
        let mut guard = self.inner.write();
        guard.tags.flush()?;
        let tmp_path = dir.join("mtree-1.snapshot.tmp");
        let final_path = dir.join("mtree-1.snapshot");
        save_snapshot(&tmp_path, &guard.mtree)?;
        fs::rename(&tmp_path, &final_path).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("rename snapshot: {e}"),
            )
        })?;
        iotdb_common::sync_parent_dir(&final_path)?;
        if let Some(mlog) = guard.mlog.as_mut() {
            mlog.reset()?;
        }
        Ok(())
    }
}

fn save_snapshot(path: &Path, mtree: &MTree) -> Result<()> {
    let payload = serde_json::to_vec(mtree).map_err(|e| {
        IoTDBError::status(TSStatusCode::MetadataError, format!("encode snapshot: {e}"))
    })?;
    let mut file = File::create(path).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::InternalServerError,
            format!("create snapshot: {e}"),
        )
    })?;
    file.write_all(SNAPSHOT_MAGIC).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::InternalServerError,
            format!("write snap hdr: {e}"),
        )
    })?;
    file.write_all(&[FORMAT_VERSION]).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::InternalServerError,
            format!("write snap ver: {e}"),
        )
    })?;
    file.write_all(&(payload.len() as u64).to_be_bytes())
        .map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("write snap len: {e}"),
            )
        })?;
    file.write_all(&payload).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::InternalServerError,
            format!("write snap body: {e}"),
        )
    })?;
    file.sync_all().map_err(|e| {
        IoTDBError::status(TSStatusCode::InternalServerError, format!("sync snap: {e}"))
    })?;
    Ok(())
}

fn load_snapshot(path: &Path) -> Result<MTree> {
    let mut file = File::open(path).map_err(|e| {
        IoTDBError::status(TSStatusCode::InternalServerError, format!("open snap: {e}"))
    })?;
    let mut hdr = [0u8; 13];
    file.read_exact(&mut hdr).map_err(|e| {
        IoTDBError::status(TSStatusCode::MetadataError, format!("read snap hdr: {e}"))
    })?;
    if &hdr[..4] != SNAPSHOT_MAGIC || hdr[4] != FORMAT_VERSION {
        return Err(IoTDBError::status(
            TSStatusCode::MetadataError,
            format!("invalid snapshot header in {}", path.display()),
        ));
    }
    let len = u64::from_be_bytes(hdr[5..13].try_into().unwrap()) as usize;
    let mut body = vec![0u8; len];
    file.read_exact(&mut body).map_err(|e| {
        IoTDBError::status(TSStatusCode::MetadataError, format!("read snap body: {e}"))
    })?;
    serde_json::from_slice(&body)
        .map_err(|e| IoTDBError::status(TSStatusCode::MetadataError, format!("decode snap: {e}")))
}

fn apply_log_entry(
    mtree: &mut MTree,
    tags: &mut TagManager,
    entry: SchemaRegionLogEntry,
) -> Result<()> {
    match entry {
        SchemaRegionLogEntry::CreateDatabase { path, ttl } => {
            let p = PartialPath::parse(&path)?;
            let _ = mtree.create_database(&p, ttl);
        }
        SchemaRegionLogEntry::DeleteDatabase { pattern } => {
            let p = PartialPath::parse(&pattern)?;
            let _ = mtree.delete_databases(&p);
        }
        SchemaRegionLogEntry::CreateTimeseries {
            path,
            spec,
            tag_offset,
        } => {
            let p = PartialPath::parse(&path)?;
            if !spec.tags.is_empty() {
                tags.index_only(&path, &spec.tags);
            }
            let _ = mtree.create_timeseries(&p, spec, tag_offset);
        }
        SchemaRegionLogEntry::CreateAlignedTimeseries { device_path, specs } => {
            let dev = PartialPath::parse(&device_path)?;
            for (spec, _) in &specs {
                if !spec.tags.is_empty() {
                    let full = format!("{device_path}.{}", spec.name);
                    tags.index_only(&full, &spec.tags);
                }
            }
            let _ = mtree.create_aligned_timeseries(&dev, specs);
        }
        SchemaRegionLogEntry::DeleteTimeseries { pattern } => {
            let p = PartialPath::parse(&pattern)?;
            if let Ok(deleted) = mtree.delete_timeseries(&p) {
                for (path, old_tags) in deleted {
                    tags.remove_from_index(&path, &old_tags);
                }
            }
        }
        SchemaRegionLogEntry::AlterTimeseries {
            path,
            op,
            tag_offset,
        } => {
            let p = PartialPath::parse(&path)?;
            if let Ok((old_tags, updated)) = mtree.alter_timeseries(&p, &op) {
                tags.remove_from_index(&path, &old_tags);
                if !updated.tags.is_empty() {
                    tags.index_only(&path, &updated.tags);
                }
                let _ = mtree.set_tag_offset(&p, tag_offset);
            }
        }
    }
    Ok(())
}
