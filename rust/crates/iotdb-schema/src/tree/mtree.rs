// Ported from: iotdb-core/datanode/src/main/java/org/apache/iotdb/db/schemaengine/schemaregion/mtree/impl/mem/MTreeBelowSGMemoryImpl.java

use std::collections::{BTreeMap, BTreeSet, HashMap};

use iotdb_common::{IoTDBError, PartialPath, Result, TSStatusCode};
use serde::{Deserialize, Serialize};
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};

/// Arena index into `MTree::nodes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct NodeId(pub usize);

/// Metadata for a leaf measurement node in the tree model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MeasurementInfo {
    pub name: String,
    pub data_type: TSDataType,
    pub encoding: TSEncoding,
    pub compressor: CompressionType,
    pub alias: Option<String>,
    pub tags: BTreeMap<String, String>,
    pub attributes: BTreeMap<String, String>,
    /// Byte offset inside `tlog.txt` (`-1` if not persisted to `tlog.txt`).
    pub tag_offset: i64,
}

/// Kind of node in the arena-backed MTree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MNodeKind {
    Root,
    Database {
        ttl: Option<i64>,
    },
    Internal,
    Device {
        is_aligned: bool,
        template_id: Option<i32>,
    },
    Measurement(MeasurementInfo),
}

/// Single node stored in the MTree arena.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MNode {
    pub id: NodeId,
    pub name: String,
    pub parent: Option<NodeId>,
    pub kind: MNodeKind,
    /// `child_name -> child NodeId` (sorted for deterministic traversal).
    pub children: BTreeMap<String, NodeId>,
    /// For device nodes: `alias -> measurement NodeId`.
    pub alias_children: HashMap<String, NodeId>,
    /// Soft-delete flag so arena indices remain stable.
    pub deleted: bool,
}

impl MNode {
    fn new(id: NodeId, name: String, parent: Option<NodeId>, kind: MNodeKind) -> Self {
        Self {
            id,
            name,
            parent,
            kind,
            children: BTreeMap::new(),
            alias_children: HashMap::new(),
            deleted: false,
        }
    }

    pub fn is_database(&self) -> bool {
        matches!(self.kind, MNodeKind::Database { .. })
    }

    pub fn is_device(&self) -> bool {
        matches!(self.kind, MNodeKind::Device { .. })
    }

    pub fn is_measurement(&self) -> bool {
        matches!(self.kind, MNodeKind::Measurement(_))
    }

    pub fn is_aligned_device(&self) -> Option<bool> {
        match self.kind {
            MNodeKind::Device { is_aligned, .. } => Some(is_aligned),
            _ => None,
        }
    }
}

/// Read-only projection returned by `SHOW TIMESERIES`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeseriesSchemaInfo {
    pub full_path: String,
    pub alias: Option<String>,
    pub database: String,
    pub data_type: TSDataType,
    pub encoding: TSEncoding,
    pub compressor: CompressionType,
    pub tags: BTreeMap<String, String>,
    pub attributes: BTreeMap<String, String>,
    pub is_aligned: bool,
}

/// Read-only projection returned by `SHOW DEVICES`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceSchemaInfo {
    pub device_path: String,
    pub database: String,
    pub is_aligned: bool,
    pub template_id: Option<i32>,
}

/// Tag filter for `SHOW TIMESERIES ... WHERE TAGS(...)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TagFilter {
    Equals { key: String, value: String },
    Contains { key: String, substring: String },
}

impl TagFilter {
    pub fn matches(&self, tags: &BTreeMap<String, String>) -> bool {
        match self {
            TagFilter::Equals { key, value } => tags.get(key).is_some_and(|v| v == value),
            TagFilter::Contains { key, substring } => tags
                .get(key)
                .is_some_and(|v| v.contains(substring.as_str())),
        }
    }
}

/// Mutation payload for `ALTER TIMESERIES ...`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlterTimeseriesOp {
    pub rename: Option<(String, String)>,
    pub set: BTreeMap<String, String>,
    pub drop: Vec<String>,
    pub add_tags: BTreeMap<String, String>,
    pub add_attributes: BTreeMap<String, String>,
    pub upsert_alias: Option<String>,
}

/// Specification for creating a single measurement inside a device.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MeasurementSpec {
    pub name: String,
    pub data_type: TSDataType,
    pub encoding: TSEncoding,
    pub compressor: CompressionType,
    pub alias: Option<String>,
    pub tags: BTreeMap<String, String>,
    pub attributes: BTreeMap<String, String>,
}

impl MeasurementSpec {
    pub fn new(
        name: impl Into<String>,
        data_type: TSDataType,
        encoding: TSEncoding,
        compressor: CompressionType,
    ) -> Self {
        Self {
            name: name.into(),
            data_type,
            encoding,
            compressor,
            alias: None,
            tags: BTreeMap::new(),
            attributes: BTreeMap::new(),
        }
    }
}

/// Arena-indexed in-memory IoTDB tree-model `MTree`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MTree {
    nodes: Vec<MNode>,
    root: NodeId,
}

impl Default for MTree {
    fn default() -> Self {
        Self::new()
    }
}

impl MTree {
    pub fn new() -> Self {
        let root_node = MNode::new(NodeId(0), "root".to_string(), None, MNodeKind::Root);
        Self {
            nodes: vec![root_node],
            root: NodeId(0),
        }
    }

    fn alloc_node(&mut self, name: String, parent: NodeId, kind: MNodeKind) -> NodeId {
        let id = NodeId(self.nodes.len());
        self.nodes
            .push(MNode::new(id, name.clone(), Some(parent), kind));
        self.nodes[parent.0].children.insert(name, id);
        id
    }

    fn validate_root_path(path: &PartialPath) -> Result<()> {
        let nodes = path.nodes();
        if nodes.is_empty() || nodes[0] != "root" {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalPath,
                format!("tree path must start with 'root': {path}"),
            ));
        }
        Ok(())
    }

    /// Creates a tree-model database (e.g. `root.sg` or `root.sg.sub`).
    pub fn create_database(&mut self, db_path: &PartialPath, ttl: Option<i64>) -> Result<()> {
        Self::validate_root_path(db_path)?;
        let segs = db_path.nodes();
        if segs.len() < 2 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalPath,
                format!("database path must have at least 2 levels: {db_path}"),
            ));
        }
        if db_path.has_wildcard() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalPath,
                format!("database path cannot contain wildcards: {db_path}"),
            ));
        }

        let mut cur = self.root;
        for (idx, seg) in segs.iter().enumerate().skip(1) {
            let is_last = idx + 1 == segs.len();
            if let Some(&child_id) = self.nodes[cur.0].children.get(seg) {
                let child = &self.nodes[child_id.0];
                if child.is_database() {
                    if is_last {
                        return Err(IoTDBError::status(
                            TSStatusCode::DatabaseAlreadyExists,
                            format!("database {db_path} already exists"),
                        ));
                    } else {
                        return Err(IoTDBError::status(
                            TSStatusCode::DatabaseConflict,
                            format!(
                                "cannot create database {db_path} under existing database {}",
                                self.full_path_of(child_id)
                            ),
                        ));
                    }
                }
                if is_last {
                    // Check if any descendant is already a database.
                    if self.has_database_descendant(child_id) {
                        return Err(IoTDBError::status(
                            TSStatusCode::DatabaseConflict,
                            format!("database {db_path} conflicts with existing child database"),
                        ));
                    }
                    self.nodes[child_id.0].kind = MNodeKind::Database { ttl };
                    return Ok(());
                }
                cur = child_id;
            } else {
                let kind = if is_last {
                    MNodeKind::Database { ttl }
                } else {
                    MNodeKind::Internal
                };
                cur = self.alloc_node(seg.clone(), cur, kind);
            }
        }
        Ok(())
    }

    fn has_database_descendant(&self, node_id: NodeId) -> bool {
        let mut stack = vec![node_id];
        while let Some(id) = stack.pop() {
            let node = &self.nodes[id.0];
            if node.deleted {
                continue;
            }
            for &child in node.children.values() {
                if self.nodes[child.0].is_database() {
                    return true;
                }
                stack.push(child);
            }
        }
        false
    }

    /// Deletes all databases matching `pattern` and returns their paths.
    pub fn delete_databases(&mut self, pattern: &PartialPath) -> Result<Vec<String>> {
        Self::validate_root_path(pattern)?;
        let matching = self.find_matching_database_ids(pattern);
        if matching.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::PathNotExist,
                format!("database {pattern} does not exist"),
            ));
        }
        let mut deleted = Vec::with_capacity(matching.len());
        for db_id in matching {
            deleted.push(self.full_path_of(db_id));
            self.mark_subtree_deleted(db_id);
            if let Some(parent) = self.nodes[db_id.0].parent {
                let name = self.nodes[db_id.0].name.clone();
                self.nodes[parent.0].children.remove(&name);
                self.prune_empty_ancestors(parent);
            }
        }
        deleted.sort();
        Ok(deleted)
    }

    /// Lists all database paths matching `pattern` (e.g. `root.**`).
    pub fn list_databases(&self, pattern: &PartialPath) -> Vec<String> {
        let mut out: Vec<String> = self
            .find_matching_database_ids(pattern)
            .into_iter()
            .map(|id| self.full_path_of(id))
            .collect();
        out.sort();
        out
    }

    fn find_matching_database_ids(&self, pattern: &PartialPath) -> Vec<NodeId> {
        let mut out = Vec::new();
        let mut stack = vec![self.root];
        while let Some(id) = stack.pop() {
            let node = &self.nodes[id.0];
            if node.deleted {
                continue;
            }
            if node.is_database() {
                let path = self.partial_path_of(id);
                if match_pattern_nodes(pattern.nodes(), path.nodes(), false) {
                    out.push(id);
                }
                continue;
            }
            for &child in node.children.values() {
                stack.push(child);
            }
        }
        out
    }

    /// Finds the owning database path for any path under `root`.
    pub fn find_database_for_path(&self, path: &PartialPath) -> Option<String> {
        let segs = path.nodes();
        if segs.first().map(String::as_str) != Some("root") {
            return None;
        }
        let mut cur = self.root;
        for seg in segs.iter().skip(1) {
            let &child = self.nodes[cur.0].children.get(seg)?;
            if self.nodes[child.0].deleted {
                return None;
            }
            if self.nodes[child.0].is_database() {
                return Some(self.full_path_of(child));
            }
            cur = child;
        }
        None
    }

    /// Ensures a database exists for `device_path`, traversing down to the device node.
    fn get_or_create_device(
        &mut self,
        device_path: &PartialPath,
        is_aligned: bool,
    ) -> Result<NodeId> {
        Self::validate_root_path(device_path)?;
        if device_path.has_wildcard() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalPath,
                format!("device path cannot contain wildcards: {device_path}"),
            ));
        }
        let segs = device_path.nodes();
        if segs.len() < 2 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalPath,
                format!("device path too short: {device_path}"),
            ));
        }

        let mut cur = self.root;
        let mut saw_db = false;
        for (idx, seg) in segs.iter().enumerate().skip(1) {
            let is_last = idx + 1 == segs.len();
            if let Some(&child_id) = self.nodes[cur.0].children.get(seg) {
                let child = &self.nodes[child_id.0];
                if child.is_measurement() {
                    return Err(IoTDBError::status(
                        TSStatusCode::PathAlreadyExist,
                        format!(
                            "node {} is already a measurement",
                            self.full_path_of(child_id)
                        ),
                    ));
                }
                if child.is_database() {
                    saw_db = true;
                }
                if is_last {
                    if !saw_db {
                        return Err(IoTDBError::status(
                            TSStatusCode::DatabaseNotExist,
                            format!("database does not exist for path {device_path}"),
                        ));
                    }
                    match self.nodes[child_id.0].kind {
                        MNodeKind::Device {
                            is_aligned: existing,
                            ..
                        } => {
                            if existing != is_aligned {
                                return Err(IoTDBError::status(
                                    TSStatusCode::AlignedTimeseriesError,
                                    format!(
                                        "device {device_path} alignment mismatch: existing={existing}, requested={is_aligned}"
                                    ),
                                ));
                            }
                        }
                        MNodeKind::Internal => {
                            self.nodes[child_id.0].kind = MNodeKind::Device {
                                is_aligned,
                                template_id: None,
                            };
                        }
                        MNodeKind::Database { .. } => {
                            // A database node itself can hold direct measurements (e.g. root.sg.s1).
                            // We allow Database node to act as a device container.
                        }
                        _ => {}
                    }
                    return Ok(child_id);
                }
                cur = child_id;
            } else {
                if !saw_db {
                    return Err(IoTDBError::status(
                        TSStatusCode::DatabaseNotExist,
                        format!("database does not exist for path {device_path}"),
                    ));
                }
                let kind = if is_last {
                    MNodeKind::Device {
                        is_aligned,
                        template_id: None,
                    }
                } else {
                    MNodeKind::Internal
                };
                cur = self.alloc_node(seg.clone(), cur, kind);
            }
        }
        Ok(cur)
    }

    /// Creates a non-aligned timeseries at `full_path` (e.g. `root.sg.d1.s1`).
    pub fn create_timeseries(
        &mut self,
        full_path: &PartialPath,
        spec: MeasurementSpec,
        tag_offset: i64,
    ) -> Result<NodeId> {
        Self::validate_root_path(full_path)?;
        if full_path.node_length() < 3 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalPath,
                format!("timeseries path must have at least 3 levels: {full_path}"),
            ));
        }
        let device_path = full_path.device_path().unwrap();
        let meas_name = full_path.measurement().to_string();
        let device_id = self.get_or_create_device(&device_path, false)?;

        self.insert_measurement_under_device(device_id, meas_name, spec, tag_offset)
    }

    /// Creates one or more aligned timeseries under `device_path`.
    pub fn create_aligned_timeseries(
        &mut self,
        device_path: &PartialPath,
        specs: Vec<(MeasurementSpec, i64)>,
    ) -> Result<Vec<NodeId>> {
        if specs.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "aligned timeseries creation requires at least one measurement",
            ));
        }
        let device_id = self.get_or_create_device(device_path, true)?;

        // Pre-validate all names & aliases before mutating for atomicity.
        let mut seen_names = BTreeSet::new();
        for (spec, _) in &specs {
            if !seen_names.insert(spec.name.clone()) {
                return Err(IoTDBError::status(
                    TSStatusCode::TimeseriesAlreadyExist,
                    format!("duplicate measurement '{}' in aligned request", spec.name),
                ));
            }
            if self.nodes[device_id.0].children.contains_key(&spec.name) {
                return Err(IoTDBError::status(
                    TSStatusCode::TimeseriesAlreadyExist,
                    format!("timeseries {}.{} already exists", device_path, spec.name),
                ));
            }
            if let Some(alias) = &spec.alias {
                if !seen_names.insert(alias.clone())
                    || self.nodes[device_id.0].children.contains_key(alias)
                    || self.nodes[device_id.0].alias_children.contains_key(alias)
                {
                    return Err(IoTDBError::status(
                        TSStatusCode::AliasAlreadyExist,
                        format!("alias '{alias}' already exists under {device_path}"),
                    ));
                }
            }
        }

        let mut ids = Vec::with_capacity(specs.len());
        for (spec, tag_offset) in specs {
            let name = spec.name.clone();
            let id = self.insert_measurement_under_device(device_id, name, spec, tag_offset)?;
            ids.push(id);
        }
        Ok(ids)
    }

    fn insert_measurement_under_device(
        &mut self,
        device_id: NodeId,
        meas_name: String,
        spec: MeasurementSpec,
        tag_offset: i64,
    ) -> Result<NodeId> {
        let dev = &self.nodes[device_id.0];
        if dev.children.contains_key(&meas_name) || dev.alias_children.contains_key(&meas_name) {
            return Err(IoTDBError::status(
                TSStatusCode::TimeseriesAlreadyExist,
                format!(
                    "timeseries {}.{} already exists",
                    self.full_path_of(device_id),
                    meas_name
                ),
            ));
        }
        if let Some(alias) = &spec.alias {
            if dev.children.contains_key(alias) || dev.alias_children.contains_key(alias) {
                return Err(IoTDBError::status(
                    TSStatusCode::AliasAlreadyExist,
                    format!(
                        "alias '{alias}' already exists under {}",
                        self.full_path_of(device_id)
                    ),
                ));
            }
        }
        let info = MeasurementInfo {
            name: meas_name.clone(),
            data_type: spec.data_type,
            encoding: spec.encoding,
            compressor: spec.compressor,
            alias: spec.alias.clone(),
            tags: spec.tags,
            attributes: spec.attributes,
            tag_offset,
        };
        let meas_id = self.alloc_node(meas_name, device_id, MNodeKind::Measurement(info));
        if let Some(alias) = spec.alias {
            self.nodes[device_id.0]
                .alias_children
                .insert(alias, meas_id);
        }
        Ok(meas_id)
    }

    /// Resolves a measurement by exact name or alias under `device_path`.
    pub fn get_measurement(
        &self,
        device_path: &PartialPath,
        measurement_or_alias: &str,
    ) -> Option<(&MeasurementInfo, bool)> {
        let dev_id = self.lookup_node(device_path)?;
        let dev = &self.nodes[dev_id.0];
        let is_aligned = dev.is_aligned_device().unwrap_or(false);
        let meas_id = dev
            .children
            .get(measurement_or_alias)
            .or_else(|| dev.alias_children.get(measurement_or_alias))
            .copied()?;
        match &self.nodes[meas_id.0].kind {
            MNodeKind::Measurement(info) => Some((info, is_aligned)),
            _ => None,
        }
    }

    /// Returns `Some(true/false)` if `device_path` exists as a device node.
    pub fn is_device_aligned(&self, device_path: &PartialPath) -> Option<bool> {
        let dev_id = self.lookup_node(device_path)?;
        self.nodes[dev_id.0].is_aligned_device()
    }

    /// Alters tags, attributes, or alias of an existing timeseries.
    /// Returns `(old_tags, updated_measurement_info)`.
    pub fn alter_timeseries(
        &mut self,
        full_path: &PartialPath,
        op: &AlterTimeseriesOp,
    ) -> Result<(BTreeMap<String, String>, MeasurementInfo)> {
        let meas_id = self.lookup_measurement_id(full_path).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::PathNotExist,
                format!("timeseries {full_path} does not exist"),
            )
        })?;
        let parent_id = self.nodes[meas_id.0].parent.unwrap();

        // Validate alias conflict first if upserting alias.
        if let Some(new_alias) = &op.upsert_alias {
            let parent = &self.nodes[parent_id.0];
            if parent.children.contains_key(new_alias)
                || parent
                    .alias_children
                    .get(new_alias)
                    .is_some_and(|&id| id != meas_id)
            {
                return Err(IoTDBError::status(
                    TSStatusCode::AliasAlreadyExist,
                    format!("alias '{new_alias}' already exists"),
                ));
            }
        }

        let old_alias;
        let old_tags;
        {
            let MNodeKind::Measurement(info) = &mut self.nodes[meas_id.0].kind else {
                unreachable!()
            };
            old_alias = info.alias.clone();
            old_tags = info.tags.clone();

            if let Some((old_k, new_k)) = &op.rename {
                if let Some(v) = info.tags.remove(old_k) {
                    info.tags.insert(new_k.clone(), v);
                } else if let Some(v) = info.attributes.remove(old_k) {
                    info.attributes.insert(new_k.clone(), v);
                } else {
                    return Err(IoTDBError::status(
                        TSStatusCode::MetadataError,
                        format!("tag/attribute '{old_k}' does not exist on {full_path}"),
                    ));
                }
            }
            for (k, v) in &op.set {
                if info.tags.contains_key(k) {
                    info.tags.insert(k.clone(), v.clone());
                } else if info.attributes.contains_key(k) {
                    info.attributes.insert(k.clone(), v.clone());
                } else {
                    return Err(IoTDBError::status(
                        TSStatusCode::MetadataError,
                        format!("tag/attribute '{k}' does not exist on {full_path}"),
                    ));
                }
            }
            for k in &op.drop {
                info.tags.remove(k);
                info.attributes.remove(k);
            }
            for (k, v) in &op.add_tags {
                info.tags.insert(k.clone(), v.clone());
            }
            for (k, v) in &op.add_attributes {
                info.attributes.insert(k.clone(), v.clone());
            }
            if let Some(new_alias) = &op.upsert_alias {
                info.alias = Some(new_alias.clone());
            }
        }

        if let Some(new_alias) = &op.upsert_alias {
            if let Some(prev) = old_alias {
                self.nodes[parent_id.0].alias_children.remove(&prev);
            }
            self.nodes[parent_id.0]
                .alias_children
                .insert(new_alias.clone(), meas_id);
        }

        let MNodeKind::Measurement(updated) = &self.nodes[meas_id.0].kind else {
            unreachable!()
        };
        Ok((old_tags, updated.clone()))
    }

    /// Updates the stored `tlog.txt` offset on a measurement node.
    pub fn set_tag_offset(&mut self, full_path: &PartialPath, offset: i64) -> Result<()> {
        let meas_id = self.lookup_measurement_id(full_path).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::PathNotExist,
                format!("timeseries {full_path} does not exist"),
            )
        })?;
        if let MNodeKind::Measurement(info) = &mut self.nodes[meas_id.0].kind {
            info.tag_offset = offset;
        }
        Ok(())
    }

    /// Deletes all timeseries matching `pattern` and returns `(full_path, old_tags)` pairs.
    pub fn delete_timeseries(
        &mut self,
        pattern: &PartialPath,
    ) -> Result<Vec<(String, BTreeMap<String, String>)>> {
        Self::validate_root_path(pattern)?;
        let meas_ids = self.collect_matching_measurement_ids(pattern, false);
        if meas_ids.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::PathNotExist,
                format!("timeseries {pattern} does not exist"),
            ));
        }
        let mut deleted = Vec::with_capacity(meas_ids.len());
        for id in meas_ids {
            let full_path = self.full_path_of(id);
            let (name, alias, tags) = match &self.nodes[id.0].kind {
                MNodeKind::Measurement(info) => {
                    (info.name.clone(), info.alias.clone(), info.tags.clone())
                }
                _ => continue,
            };
            self.nodes[id.0].deleted = true;
            if let Some(parent_id) = self.nodes[id.0].parent {
                self.nodes[parent_id.0].children.remove(&name);
                if let Some(a) = alias {
                    self.nodes[parent_id.0].alias_children.remove(&a);
                }
                self.prune_empty_ancestors(parent_id);
            }
            deleted.push((full_path, tags));
        }
        deleted.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(deleted)
    }

    /// Queries timeseries matching `pattern` (with optional prefix match & tag filter).
    pub fn match_timeseries(
        &self,
        pattern: &PartialPath,
        is_prefix_match: bool,
        tag_filter: Option<&TagFilter>,
    ) -> Result<Vec<TimeseriesSchemaInfo>> {
        Self::validate_root_path(pattern)?;
        let ids = self.collect_matching_measurement_ids(pattern, is_prefix_match);
        let mut out = Vec::with_capacity(ids.len());
        for id in ids {
            let MNodeKind::Measurement(info) = &self.nodes[id.0].kind else {
                continue;
            };
            if let Some(filter) = tag_filter {
                if !filter.matches(&info.tags) {
                    continue;
                }
            }
            let full_path = self.full_path_of(id);
            let parent_id = self.nodes[id.0].parent.unwrap();
            let is_aligned = self.nodes[parent_id.0].is_aligned_device().unwrap_or(false);
            let database = self.owning_database_of(id).unwrap_or_default();
            out.push(TimeseriesSchemaInfo {
                full_path,
                alias: info.alias.clone(),
                database,
                data_type: info.data_type,
                encoding: info.encoding,
                compressor: info.compressor,
                tags: info.tags.clone(),
                attributes: info.attributes.clone(),
                is_aligned,
            });
        }
        out.sort_by(|a, b| a.full_path.cmp(&b.full_path));
        Ok(out)
    }

    /// Queries devices matching `pattern`.
    pub fn match_devices(
        &self,
        pattern: &PartialPath,
        is_prefix_match: bool,
    ) -> Result<Vec<DeviceSchemaInfo>> {
        Self::validate_root_path(pattern)?;
        let mut out = Vec::new();
        for node in &self.nodes {
            if node.deleted {
                continue;
            }
            let is_device_with_series = match node.kind {
                MNodeKind::Device { .. } => node
                    .children
                    .values()
                    .any(|&c| !self.nodes[c.0].deleted && self.nodes[c.0].is_measurement()),
                MNodeKind::Database { .. } => node
                    .children
                    .values()
                    .any(|&c| !self.nodes[c.0].deleted && self.nodes[c.0].is_measurement()),
                _ => false,
            };
            if !is_device_with_series {
                continue;
            }
            let path = self.partial_path_of(node.id);
            if !match_pattern_nodes(pattern.nodes(), path.nodes(), is_prefix_match) {
                continue;
            }
            let (is_aligned, template_id) = match node.kind {
                MNodeKind::Device {
                    is_aligned,
                    template_id,
                } => (is_aligned, template_id),
                _ => (false, None),
            };
            let database = self.owning_database_of(node.id).unwrap_or_default();
            out.push(DeviceSchemaInfo {
                device_path: path.to_string(),
                database,
                is_aligned,
                template_id,
            });
        }
        out.sort_by(|a, b| a.device_path.cmp(&b.device_path));
        Ok(out)
    }

    /// Counts distinct nodes at `level` (0 = `root`) matching `pattern`.
    pub fn count_nodes_at_level(&self, pattern: &PartialPath, level: usize) -> Result<usize> {
        Self::validate_root_path(pattern)?;
        let mut count = 0usize;
        for node in &self.nodes {
            if node.deleted {
                continue;
            }
            let path = self.partial_path_of(node.id);
            if path.node_length() == level + 1
                && match_pattern_nodes(pattern.nodes(), path.nodes(), false)
            {
                count += 1;
            }
        }
        Ok(count)
    }

    /// Returns all active measurement nodes with `(full_path, MeasurementInfo)` for rebuilding tag indexes.
    pub fn all_measurements(&self) -> Vec<(String, MeasurementInfo)> {
        let mut out = Vec::new();
        for node in &self.nodes {
            if node.deleted {
                continue;
            }
            if let MNodeKind::Measurement(info) = &node.kind {
                out.push((self.full_path_of(node.id), info.clone()));
            }
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    fn collect_matching_measurement_ids(
        &self,
        pattern: &PartialPath,
        is_prefix_match: bool,
    ) -> Vec<NodeId> {
        let mut out = Vec::new();
        for node in &self.nodes {
            if node.deleted || !node.is_measurement() {
                continue;
            }
            let path = self.partial_path_of(node.id);
            if match_pattern_nodes(pattern.nodes(), path.nodes(), is_prefix_match) {
                out.push(node.id);
                continue;
            }
            // Also check alias match on the final segment!
            if let MNodeKind::Measurement(info) = &node.kind {
                if let Some(alias) = &info.alias {
                    let mut alias_nodes = path.nodes().to_vec();
                    if let Some(last) = alias_nodes.last_mut() {
                        *last = alias.clone();
                    }
                    if match_pattern_nodes(pattern.nodes(), &alias_nodes, is_prefix_match) {
                        out.push(node.id);
                    }
                }
            }
        }
        out
    }

    fn lookup_node(&self, path: &PartialPath) -> Option<NodeId> {
        let segs = path.nodes();
        if segs.first().map(String::as_str) != Some("root") {
            return None;
        }
        let mut cur = self.root;
        for seg in segs.iter().skip(1) {
            let &child = self.nodes[cur.0].children.get(seg)?;
            if self.nodes[child.0].deleted {
                return None;
            }
            cur = child;
        }
        Some(cur)
    }

    fn lookup_measurement_id(&self, full_path: &PartialPath) -> Option<NodeId> {
        let dev_path = full_path.device_path()?;
        let dev_id = self.lookup_node(&dev_path)?;
        let meas = full_path.measurement();
        let dev = &self.nodes[dev_id.0];
        let id = dev
            .children
            .get(meas)
            .or_else(|| dev.alias_children.get(meas))
            .copied()?;
        if !self.nodes[id.0].deleted && self.nodes[id.0].is_measurement() {
            Some(id)
        } else {
            None
        }
    }

    fn mark_subtree_deleted(&mut self, root_id: NodeId) {
        let mut stack = vec![root_id];
        while let Some(id) = stack.pop() {
            self.nodes[id.0].deleted = true;
            let children: Vec<NodeId> = self.nodes[id.0].children.values().copied().collect();
            self.nodes[id.0].children.clear();
            self.nodes[id.0].alias_children.clear();
            stack.extend(children);
        }
    }

    fn prune_empty_ancestors(&mut self, mut cur: NodeId) {
        loop {
            let node = &self.nodes[cur.0];
            if matches!(node.kind, MNodeKind::Root | MNodeKind::Database { .. })
                || !node.children.is_empty()
            {
                break;
            }
            let Some(parent) = node.parent else { break };
            let name = node.name.clone();
            self.nodes[cur.0].deleted = true;
            self.nodes[parent.0].children.remove(&name);
            cur = parent;
        }
    }

    fn partial_path_of(&self, mut id: NodeId) -> PartialPath {
        let mut segs = Vec::new();
        loop {
            let node = &self.nodes[id.0];
            segs.push(node.name.clone());
            match node.parent {
                Some(p) => id = p,
                None => break,
            }
        }
        segs.reverse();
        PartialPath::from_nodes(segs).expect("non-empty MTree path")
    }

    fn full_path_of(&self, id: NodeId) -> String {
        self.partial_path_of(id).to_string()
    }

    fn owning_database_of(&self, mut id: NodeId) -> Option<String> {
        loop {
            let node = &self.nodes[id.0];
            if node.is_database() {
                return Some(self.full_path_of(id));
            }
            id = node.parent?;
        }
    }
}

/// Matches a target node list against a pattern node list, supporting:
/// - `*` (single-level wildcard)
/// - `**` (zero or more levels)
/// - within-segment glob `*` (e.g. `s*`, `*temp*`)
/// - `is_prefix_match = true` (pattern acts as prefix, as in `SHOW TIMESERIES root.sg`)
pub fn match_pattern_nodes(pattern: &[String], target: &[String], is_prefix_match: bool) -> bool {
    if is_prefix_match {
        // In IoTDB, prefix match appends `**` semantics so `root.sg` matches `root.sg.d1.s1`.
        let mut extended = pattern.to_vec();
        if extended.last().map(String::as_str) != Some("**") {
            extended.push("**".to_string());
        }
        return match_nodes_rec(&extended, target);
    }
    match_nodes_rec(pattern, target)
}

fn match_nodes_rec(pattern: &[String], target: &[String]) -> bool {
    match (pattern.first(), target.first()) {
        (None, None) => true,
        (Some(p), _) if p == "**" => {
            match_nodes_rec(&pattern[1..], target)
                || (!target.is_empty() && match_nodes_rec(pattern, &target[1..]))
        }
        (Some(p), Some(t)) if match_single_segment(p, t) => {
            match_nodes_rec(&pattern[1..], &target[1..])
        }
        _ => false,
    }
}

fn match_single_segment(pattern: &str, target: &str) -> bool {
    if pattern == "*" || pattern == target {
        return true;
    }
    if !pattern.contains('*') {
        return false;
    }
    // Simple glob match with `*` wildcards inside a single segment.
    let p_chars: Vec<char> = pattern.chars().collect();
    let t_chars: Vec<char> = target.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_idx: Option<usize> = None;
    let mut match_idx = 0usize;

    while ti < t_chars.len() {
        if pi < p_chars.len() && p_chars[pi] == t_chars[ti] {
            pi += 1;
            ti += 1;
        } else if pi < p_chars.len() && p_chars[pi] == '*' {
            star_idx = Some(pi);
            match_idx = ti;
            pi += 1;
        } else if let Some(si) = star_idx {
            pi = si + 1;
            match_idx += 1;
            ti = match_idx;
        } else {
            return false;
        }
    }
    while pi < p_chars.len() && p_chars[pi] == '*' {
        pi += 1;
    }
    pi == p_chars.len()
}
