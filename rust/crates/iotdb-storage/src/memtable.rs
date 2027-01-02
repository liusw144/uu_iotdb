// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/memtable/AbstractMemTable.java#AbstractMemTable
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/memtable/PrimitiveMemTable.java#PrimitiveMemTable
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/memtable/WritableMemChunk.java#WritableMemChunk
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/memtable/AlignedWritableMemChunk.java#AlignedWritableMemChunk
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/memtable/WritableMemChunkGroup.java#WritableMemChunkGroup
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/memtable/AlignedWritableMemChunkGroup.java#AlignedWritableMemChunkGroup
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/memtable/ReadOnlyMemChunk.java#ReadOnlyMemChunk
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/memtable/AlignedReadOnlyMemChunk.java#AlignedReadOnlyMemChunk

use std::collections::{BTreeMap, BTreeSet};

use iotdb_common::{IoTDBError, PartialPath, Result, TSStatusCode};
use iotdb_plan_serde::{
    DeleteDataNode, InsertRowNode, InsertRowsNode, InsertTabletNode, RelationalInsertRowNode,
    RelationalInsertRowsNode, RelationalInsertTabletNode, TsTableColumnCategory, WritePlanNode,
};
use tsfile::device_id::{DeviceID, StringArrayDeviceID};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;

use crate::tvlist::{AlignedRow, AlignedTVList, TVList};

/// Inclusive closed time range `[start_time, end_time]` for in-MemTable deletions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeRange {
    pub start_time: i64,
    pub end_time: i64,
}

impl TimeRange {
    pub const fn new(start_time: i64, end_time: i64) -> Self {
        Self {
            start_time,
            end_time,
        }
    }

    #[inline]
    pub const fn contains(&self, t: i64) -> bool {
        t >= self.start_time && t <= self.end_time
    }
}

fn is_deleted(t: i64, ranges: &[TimeRange]) -> bool {
    ranges.iter().any(|r| r.contains(t))
}

/// Immutable read-only snapshot of a single non-aligned series in a MemTable (`ReadOnlyMemChunk.java`).
#[derive(Debug, Clone, PartialEq)]
pub struct ReadOnlyMemChunk {
    pub schema: MeasurementSchema,
    pub points: Vec<(i64, TsValue)>,
}

impl ReadOnlyMemChunk {
    pub fn is_empty(&self) -> bool {
        self.points.is_empty()
    }

    pub fn len(&self) -> usize {
        self.points.len()
    }

    pub fn min_time(&self) -> Option<i64> {
        self.points.first().map(|(t, _)| *t)
    }

    pub fn max_time(&self) -> Option<i64> {
        self.points.last().map(|(t, _)| *t)
    }

    pub fn iter(&self) -> impl Iterator<Item = &(i64, TsValue)> {
        self.points.iter()
    }
}

/// Immutable read-only snapshot of an aligned device in a MemTable (`AlignedReadOnlyMemChunk.java`).
#[derive(Debug, Clone, PartialEq)]
pub struct AlignedReadOnlyMemChunk {
    pub schemas: Vec<MeasurementSchema>,
    pub rows: Vec<AlignedRow>,
}

impl AlignedReadOnlyMemChunk {
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn min_time(&self) -> Option<i64> {
        self.rows.first().map(|r| r.time)
    }

    pub fn max_time(&self) -> Option<i64> {
        self.rows.last().map(|r| r.time)
    }

    pub fn iter(&self) -> impl Iterator<Item = &AlignedRow> {
        self.rows.iter()
    }
}

/// Writable chunk for a single non-aligned measurement (`WritableMemChunk.java`).
#[derive(Debug, Clone)]
pub struct WritableMemChunk {
    schema: MeasurementSchema,
    tvlist: TVList,
    deletions: Vec<TimeRange>,
}

impl WritableMemChunk {
    pub fn new(schema: MeasurementSchema) -> Result<Self> {
        let tvlist = TVList::new(schema.data_type)?;
        Ok(Self {
            schema,
            tvlist,
            deletions: Vec::new(),
        })
    }

    pub fn schema(&self) -> &MeasurementSchema {
        &self.schema
    }

    pub fn write(&mut self, time: i64, value: &TsValue) -> Result<()> {
        self.tvlist.put(time, value)
    }

    pub fn write_batch(&mut self, times: &[i64], values: &[Option<TsValue>]) -> Result<()> {
        self.tvlist.put_batch(times, values)
    }

    pub fn delete(&mut self, start_time: i64, end_time: i64) {
        self.tvlist.delete_range(start_time, end_time);
    }

    pub fn row_count(&self) -> usize {
        self.tvlist.row_count()
    }

    pub fn memory_size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.tvlist.memory_size()
            + self.deletions.capacity() * std::mem::size_of::<TimeRange>()
    }

    pub fn min_time(&self) -> Option<i64> {
        self.tvlist.min_time()
    }

    pub fn max_time(&self) -> Option<i64> {
        self.tvlist.max_time()
    }

    /// Produces a sorted, deduplicated read-only snapshot with deletions applied.
    pub fn snapshot(&self, extra_deletions: &[TimeRange]) -> ReadOnlyMemChunk {
        let mut points = self.tvlist.sorted_dedup_points();
        if !self.deletions.is_empty() || !extra_deletions.is_empty() {
            points.retain(|(t, _)| {
                !is_deleted(*t, &self.deletions) && !is_deleted(*t, extra_deletions)
            });
        }
        ReadOnlyMemChunk {
            schema: self.schema.clone(),
            points,
        }
    }
}

/// Writable chunk for an aligned device (`AlignedWritableMemChunk.java`).
#[derive(Debug, Clone)]
pub struct AlignedWritableMemChunk {
    schemas: Vec<MeasurementSchema>,
    measurement_to_col: BTreeMap<String, usize>,
    tvlist: AlignedTVList,
    column_deletions: Vec<Vec<TimeRange>>,
    time_deletions: Vec<TimeRange>,
}

impl AlignedWritableMemChunk {
    pub fn new(initial_schemas: Vec<MeasurementSchema>) -> Result<Self> {
        let mut measurement_to_col = BTreeMap::new();
        let mut dts = Vec::with_capacity(initial_schemas.len());
        for (i, s) in initial_schemas.iter().enumerate() {
            measurement_to_col.insert(s.measurement_name.clone(), i);
            dts.push(s.data_type);
        }
        let col_cnt = initial_schemas.len();
        Ok(Self {
            schemas: initial_schemas,
            measurement_to_col,
            tvlist: AlignedTVList::new(dts)?,
            column_deletions: vec![Vec::new(); col_cnt],
            time_deletions: Vec::new(),
        })
    }

    pub fn schemas(&self) -> &[MeasurementSchema] {
        &self.schemas
    }

    pub fn row_count(&self) -> usize {
        self.tvlist.row_count()
    }

    pub fn memory_size(&self) -> usize {
        let del_bytes: usize = self
            .column_deletions
            .iter()
            .map(|v| v.capacity() * std::mem::size_of::<TimeRange>())
            .sum();
        std::mem::size_of::<Self>()
            + self.tvlist.memory_size()
            + del_bytes
            + self.time_deletions.capacity() * std::mem::size_of::<TimeRange>()
    }

    pub fn min_time(&self) -> Option<i64> {
        self.tvlist.min_time()
    }

    pub fn max_time(&self) -> Option<i64> {
        self.tvlist.max_time()
    }

    fn ensure_columns(&mut self, incoming: &[MeasurementSchema]) -> Result<Vec<usize>> {
        let mut col_indices = Vec::with_capacity(incoming.len());
        for schema in incoming {
            if let Some(&idx) = self.measurement_to_col.get(&schema.measurement_name) {
                if self.schemas[idx].data_type != schema.data_type {
                    return Err(IoTDBError::status(
                        TSStatusCode::DataTypeMismatch,
                        format!(
                            "aligned measurement '{}' type mismatch: existing {:?} vs incoming {:?}",
                            schema.measurement_name, self.schemas[idx].data_type, schema.data_type
                        ),
                    ));
                }
                col_indices.push(idx);
            } else {
                let idx = self.tvlist.extend_column(schema.data_type)?;
                self.schemas.push(schema.clone());
                self.measurement_to_col
                    .insert(schema.measurement_name.clone(), idx);
                self.column_deletions.push(Vec::new());
                col_indices.push(idx);
            }
        }
        Ok(col_indices)
    }

    pub fn write_row(
        &mut self,
        time: i64,
        schemas: &[MeasurementSchema],
        values: &[Option<TsValue>],
    ) -> Result<()> {
        if schemas.len() != values.len() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "AlignedWritableMemChunk::write_row schema/value length mismatch",
            ));
        }
        let mapping = self.ensure_columns(schemas)?;
        let mut full_row = vec![None; self.schemas.len()];
        for (i, &col_idx) in mapping.iter().enumerate() {
            full_row[col_idx] = values[i].clone();
        }
        self.tvlist.put_row(time, &full_row)
    }

    pub fn write_tablet(
        &mut self,
        times: &[i64],
        schemas: &[MeasurementSchema],
        columns: &[Vec<Option<TsValue>>],
    ) -> Result<()> {
        if schemas.len() != columns.len() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "AlignedWritableMemChunk::write_tablet schema/column length mismatch",
            ));
        }
        let mapping = self.ensure_columns(schemas)?;
        let mut full_row = vec![None; self.schemas.len()];
        for (r, &t) in times.iter().enumerate() {
            full_row.fill(None);
            for (i, &col_idx) in mapping.iter().enumerate() {
                if r < columns[i].len() {
                    full_row[col_idx] = columns[i][r].clone();
                }
            }
            self.tvlist.put_row(t, &full_row)?;
        }
        Ok(())
    }

    pub fn delete_measurement(&mut self, measurement: &str, start_time: i64, end_time: i64) {
        if let Some(&idx) = self.measurement_to_col.get(measurement) {
            self.tvlist.delete_column_range(idx, start_time, end_time);
        }
    }

    pub fn delete_all(&mut self, start_time: i64, end_time: i64) {
        self.tvlist.delete_all_range(start_time, end_time);
    }

    /// Produces a sorted, null-merged read-only snapshot with optional column projection and deletions.
    pub fn snapshot(
        &self,
        projected_measurements: Option<&[&str]>,
        extra_deletions: &[TimeRange],
    ) -> AlignedReadOnlyMemChunk {
        let selected_cols: Vec<Option<usize>> = match projected_measurements {
            Some(names) => names
                .iter()
                .map(|&name| self.measurement_to_col.get(name).copied())
                .collect(),
            None => (0..self.schemas.len()).map(Some).collect(),
        };

        let out_schemas: Vec<MeasurementSchema> = match projected_measurements {
            Some(names) => names
                .iter()
                .zip(selected_cols.iter())
                .filter_map(|(_, opt_idx)| opt_idx.map(|i| self.schemas[i].clone()))
                .collect(),
            None => self.schemas.clone(),
        };
        let active_col_indices: Vec<usize> = selected_cols.into_iter().flatten().collect();

        let merged = self.tvlist.sorted_merged_rows(true);
        let mut rows = Vec::with_capacity(merged.len());
        for row in merged {
            if is_deleted(row.time, &self.time_deletions) || is_deleted(row.time, extra_deletions) {
                continue;
            }
            let mut proj_vals = Vec::with_capacity(active_col_indices.len());
            let mut any_non_null = false;
            for &c in &active_col_indices {
                let cell = if is_deleted(row.time, &self.column_deletions[c]) {
                    None
                } else {
                    row.values[c].clone()
                };
                if cell.is_some() {
                    any_non_null = true;
                }
                proj_vals.push(cell);
            }
            if any_non_null {
                rows.push(AlignedRow {
                    time: row.time,
                    values: proj_vals,
                });
            }
        }

        AlignedReadOnlyMemChunk {
            schemas: out_schemas,
            rows,
        }
    }
}

/// Non-aligned device chunk group (`WritableMemChunkGroup.java`).
#[derive(Debug, Clone, Default)]
pub struct WritableMemChunkGroup {
    chunks: BTreeMap<String, WritableMemChunk>,
}

impl WritableMemChunkGroup {
    pub fn new() -> Self {
        Self {
            chunks: BTreeMap::new(),
        }
    }

    pub fn chunks(&self) -> &BTreeMap<String, WritableMemChunk> {
        &self.chunks
    }

    pub fn write_row(
        &mut self,
        time: i64,
        schemas: &[MeasurementSchema],
        values: &[Option<TsValue>],
    ) -> Result<usize> {
        let mut points_written = 0;
        for (schema, val_opt) in schemas.iter().zip(values.iter()) {
            let Some(val) = val_opt else {
                continue;
            };
            let chunk = match self.chunks.get_mut(&schema.measurement_name) {
                Some(c) => c,
                None => {
                    let c = WritableMemChunk::new(schema.clone())?;
                    self.chunks.insert(schema.measurement_name.clone(), c);
                    self.chunks.get_mut(&schema.measurement_name).unwrap()
                }
            };
            chunk.write(time, val)?;
            points_written += 1;
        }
        Ok(points_written)
    }

    pub fn write_tablet(
        &mut self,
        times: &[i64],
        schemas: &[MeasurementSchema],
        columns: &[Vec<Option<TsValue>>],
    ) -> Result<usize> {
        let mut points_written = 0;
        for (schema, col) in schemas.iter().zip(columns.iter()) {
            let non_null_cnt = col.iter().filter(|v| v.is_some()).count();
            if non_null_cnt == 0 {
                continue;
            }
            let chunk = match self.chunks.get_mut(&schema.measurement_name) {
                Some(c) => c,
                None => {
                    let c = WritableMemChunk::new(schema.clone())?;
                    self.chunks.insert(schema.measurement_name.clone(), c);
                    self.chunks.get_mut(&schema.measurement_name).unwrap()
                }
            };
            chunk.write_batch(times, col)?;
            points_written += non_null_cnt;
        }
        Ok(points_written)
    }

    pub fn delete(&mut self, measurement: Option<&str>, start_time: i64, end_time: i64) {
        match measurement {
            Some(m) => {
                if let Some(c) = self.chunks.get_mut(m) {
                    c.delete(start_time, end_time);
                }
            }
            None => {
                for c in self.chunks.values_mut() {
                    c.delete(start_time, end_time);
                }
            }
        }
    }

    pub fn memory_size(&self) -> usize {
        self.chunks
            .values()
            .map(WritableMemChunk::memory_size)
            .sum()
    }
}

/// Aligned device chunk group (`AlignedWritableMemChunkGroup.java`).
#[derive(Debug, Clone)]
pub struct AlignedWritableMemChunkGroup {
    chunk: AlignedWritableMemChunk,
}

impl AlignedWritableMemChunkGroup {
    pub fn new(initial_schemas: Vec<MeasurementSchema>) -> Result<Self> {
        Ok(Self {
            chunk: AlignedWritableMemChunk::new(initial_schemas)?,
        })
    }

    pub fn chunk(&self) -> &AlignedWritableMemChunk {
        &self.chunk
    }

    pub fn chunk_mut(&mut self) -> &mut AlignedWritableMemChunk {
        &mut self.chunk
    }

    pub fn memory_size(&self) -> usize {
        self.chunk.memory_size()
    }
}

/// Per-device storage inside [`PrimitiveMemTable`].
#[derive(Debug, Clone)]
pub enum MemChunkGroup {
    NonAligned(WritableMemChunkGroup),
    Aligned(AlignedWritableMemChunkGroup),
}

impl MemChunkGroup {
    pub fn is_aligned(&self) -> bool {
        matches!(self, Self::Aligned(_))
    }

    pub fn memory_size(&self) -> usize {
        match self {
            Self::NonAligned(g) => g.memory_size(),
            Self::Aligned(g) => g.memory_size(),
        }
    }
}

/// In-memory write buffer for a DataRegion (`PrimitiveMemTable.java` / `AbstractMemTable.java`).
#[derive(Debug, Clone)]
pub struct PrimitiveMemTable {
    memtable_id: i64,
    /// All WAL `memtable_id`s whose entries have been absorbed into this MemTable across
    /// writes and crash-recovery restarts. Every id in this set must be retired in the WAL
    /// checkpoint log once no active or immutable MemTable references it.
    wal_memtable_ids: BTreeSet<i64>,
    database: String,
    data_region_id: String,
    version: i64,
    devices: BTreeMap<DeviceID, MemChunkGroup>,
    /// v4 Table-model schemas observed during relational writes so flushed TsFiles include
    /// `table_schema_map` (readable by `DeviceTableModelReader` & Java IoTDB Table `LOAD`).
    table_schemas: BTreeMap<String, tsfile::metadata::TableSchema>,
    total_points: u64,
    min_time: i64,
    max_time: i64,
}

impl PrimitiveMemTable {
    pub fn new(
        memtable_id: i64,
        database: impl Into<String>,
        data_region_id: impl Into<String>,
    ) -> Self {
        let mut wal_memtable_ids = BTreeSet::new();
        wal_memtable_ids.insert(memtable_id);
        Self {
            memtable_id,
            wal_memtable_ids,
            database: database.into(),
            data_region_id: data_region_id.into(),
            version: 0,
            devices: BTreeMap::new(),
            table_schemas: BTreeMap::new(),
            total_points: 0,
            min_time: i64::MAX,
            max_time: i64::MIN,
        }
    }

    pub fn memtable_id(&self) -> i64 {
        self.memtable_id
    }

    pub fn record_wal_memtable_id(&mut self, id: i64) {
        self.wal_memtable_ids.insert(id);
    }

    pub fn wal_memtable_ids(&self) -> &BTreeSet<i64> {
        &self.wal_memtable_ids
    }

    pub fn database(&self) -> &str {
        &self.database
    }

    pub fn data_region_id(&self) -> &str {
        &self.data_region_id
    }

    pub fn version(&self) -> i64 {
        self.version
    }

    pub fn set_version(&mut self, version: i64) {
        self.version = version;
    }

    pub fn devices(&self) -> &BTreeMap<DeviceID, MemChunkGroup> {
        &self.devices
    }

    pub fn table_schemas(&self) -> &BTreeMap<String, tsfile::metadata::TableSchema> {
        &self.table_schemas
    }

    fn record_table_schema(
        &mut self,
        table_name: &str,
        schemas: &[MeasurementSchema],
        categories: &[TsTableColumnCategory],
    ) {
        use tsfile::enums::ColumnCategory as TsColCat;
        use tsfile::metadata::TableSchema;

        let key = table_name.to_ascii_lowercase();
        let entry = self.table_schemas.entry(key.clone()).or_insert_with(|| {
            TableSchema::new(key, Vec::new(), Vec::new()).expect("valid empty table schema")
        });
        for (schema, &cat) in schemas.iter().zip(categories.iter()) {
            let ts_cat = match cat {
                TsTableColumnCategory::Tag => TsColCat::Tag,
                TsTableColumnCategory::Field => TsColCat::Field,
                TsTableColumnCategory::Attribute | TsTableColumnCategory::Time => continue,
            };
            let already = entry.column_schemas.iter().any(|c| {
                c.measurement_name
                    .eq_ignore_ascii_case(&schema.measurement_name)
            });
            if !already {
                entry.column_schemas.push(schema.clone());
                entry.column_categories.push(ts_cat);
            }
        }
    }

    pub fn device_count(&self) -> usize {
        self.devices.len()
    }

    pub fn total_points(&self) -> u64 {
        self.total_points
    }

    pub fn is_empty(&self) -> bool {
        self.devices.is_empty()
    }

    pub fn min_time(&self) -> Option<i64> {
        if self.min_time == i64::MAX {
            None
        } else {
            Some(self.min_time)
        }
    }

    pub fn max_time(&self) -> Option<i64> {
        if self.max_time == i64::MIN {
            None
        } else {
            Some(self.max_time)
        }
    }

    /// Total estimated memory usage in bytes across all devices and chunks.
    pub fn mem_size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self
                .devices
                .values()
                .map(MemChunkGroup::memory_size)
                .sum::<usize>()
    }

    fn update_time_bounds(&mut self, t: i64) {
        if t < self.min_time {
            self.min_time = t;
        }
        if t > self.max_time {
            self.max_time = t;
        }
    }

    /// Unified dispatcher for WAL replay and write pipeline (`WritePlanNode`).
    pub fn apply_write_plan_node(&mut self, node: &WritePlanNode) -> Result<()> {
        match node {
            WritePlanNode::InsertRow(n) => self.insert_row(n),
            WritePlanNode::InsertTablet(n) => self.insert_tablet(n),
            WritePlanNode::InsertRows(n) => self.insert_rows(n),
            WritePlanNode::RelationalInsertRow(n) => self.insert_relational_row(n),
            WritePlanNode::RelationalInsertTablet(n) => self.insert_relational_tablet(n),
            WritePlanNode::RelationalInsertRows(n) => self.insert_relational_rows(n),
            WritePlanNode::DeleteData(n) => self.delete(n),
        }
    }

    /// Inserts a tree-model `InsertRowNode`.
    pub fn insert_row(&mut self, node: &InsertRowNode) -> Result<()> {
        let device_id = parse_tree_device_id(&node.device_path)?;
        self.insert_row_for_device(
            device_id,
            node.is_aligned,
            node.time,
            &node.schemas,
            &node.values,
        )
    }

    /// Inserts a tree-model `InsertTabletNode`.
    pub fn insert_tablet(&mut self, node: &InsertTabletNode) -> Result<()> {
        let device_id = parse_tree_device_id(&node.device_path)?;
        self.insert_tablet_for_device(
            device_id,
            node.is_aligned,
            &node.times,
            &node.schemas,
            &node.columns,
        )
    }

    /// Inserts a batch of tree-model rows (`InsertRowsNode`).
    pub fn insert_rows(&mut self, node: &InsertRowsNode) -> Result<()> {
        for r in &node.rows {
            self.insert_row(r)?;
        }
        Ok(())
    }

    /// Inserts a table-model `RelationalInsertRowNode`.
    /// Extracts `TAG` columns to form the v4 `StringArrayDeviceID` (`[table, tag0, tag1, ...]`)
    /// and writes `FIELD` columns into an `AlignedWritableMemChunkGroup`.
    pub fn insert_relational_row(&mut self, node: &RelationalInsertRowNode) -> Result<()> {
        let table_name = node.inner.device_path.to_ascii_lowercase();
        self.record_table_schema(&table_name, &node.inner.schemas, &node.column_categories);
        let mut segments: Vec<Option<String>> = vec![Some(table_name)];
        let mut field_schemas = Vec::new();
        let mut field_values = Vec::new();

        for (i, &cat) in node.column_categories.iter().enumerate() {
            match cat {
                TsTableColumnCategory::Tag => {
                    segments.push(value_to_opt_tag_string(&node.inner.values[i]));
                }
                TsTableColumnCategory::Field => {
                    field_schemas.push(node.inner.schemas[i].clone());
                    field_values.push(node.inner.values[i].clone());
                }
                TsTableColumnCategory::Attribute | TsTableColumnCategory::Time => {}
            }
        }
        let device_id = DeviceID::StringArray(StringArrayDeviceID::from_segments(segments)?);
        self.insert_row_for_device(
            device_id,
            true,
            node.inner.time,
            &field_schemas,
            &field_values,
        )
    }

    /// Inserts a table-model `RelationalInsertTabletNode` (may span multiple devices via TAG values).
    pub fn insert_relational_tablet(&mut self, node: &RelationalInsertTabletNode) -> Result<()> {
        let table_name = node.inner.device_path.to_ascii_lowercase();
        self.record_table_schema(&table_name, &node.inner.schemas, &node.column_categories);
        let mut tag_indices = Vec::new();
        let mut field_indices = Vec::new();
        let mut field_schemas = Vec::new();

        for (i, &cat) in node.column_categories.iter().enumerate() {
            match cat {
                TsTableColumnCategory::Tag => tag_indices.push(i),
                TsTableColumnCategory::Field => {
                    field_indices.push(i);
                    field_schemas.push(node.inner.schemas[i].clone());
                }
                TsTableColumnCategory::Attribute | TsTableColumnCategory::Time => {}
            }
        }

        let mut row_vals = Vec::with_capacity(field_indices.len());
        for (r, &t) in node.inner.times.iter().enumerate() {
            let mut segments = Vec::with_capacity(1 + tag_indices.len());
            segments.push(Some(table_name.clone()));
            for &ti in &tag_indices {
                segments.push(value_to_opt_tag_string(&node.inner.columns[ti][r]));
            }
            let device_id = DeviceID::StringArray(StringArrayDeviceID::from_segments(segments)?);
            row_vals.clear();
            for &fi in &field_indices {
                row_vals.push(node.inner.columns[fi][r].clone());
            }
            self.insert_row_for_device(device_id, true, t, &field_schemas, &row_vals)?;
        }
        Ok(())
    }

    /// Inserts a batch of table-model rows (`RelationalInsertRowsNode`).
    pub fn insert_relational_rows(&mut self, node: &RelationalInsertRowsNode) -> Result<()> {
        for r in &node.rows {
            self.insert_relational_row(r)?;
        }
        Ok(())
    }

    /// Applies a `DeleteDataNode` across all matching devices and measurements in this MemTable.
    pub fn delete(&mut self, node: &DeleteDataNode) -> Result<()> {
        for raw_path in &node.paths {
            let pattern = PartialPath::parse(raw_path)?;
            for (device_id, group) in &mut self.devices {
                let dev_str = device_id.to_string();
                match group {
                    MemChunkGroup::NonAligned(g) => {
                        for (meas, chunk) in &mut g.chunks {
                            let full = PartialPath::parse(&format!("{dev_str}.{meas}"))?;
                            if pattern.match_full_path(&full) {
                                chunk.delete(node.start_time, node.end_time);
                            }
                        }
                    }
                    MemChunkGroup::Aligned(g) => {
                        let dev_wildcard = PartialPath::parse(&format!("{dev_str}.*"))?;
                        if pattern.match_full_path(&dev_wildcard) {
                            g.chunk_mut().delete_all(node.start_time, node.end_time);
                        } else {
                            let meas_names: Vec<String> = g
                                .chunk()
                                .schemas()
                                .iter()
                                .map(|s| s.measurement_name.clone())
                                .collect();
                            for meas in meas_names {
                                let full = PartialPath::parse(&format!("{dev_str}.{meas}"))?;
                                if pattern.match_full_path(&full) {
                                    g.chunk_mut().delete_measurement(
                                        &meas,
                                        node.start_time,
                                        node.end_time,
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Queries a read-only snapshot for a single non-aligned series.
    pub fn query_non_aligned(
        &self,
        device_id: &DeviceID,
        measurement: &str,
        extra_deletions: &[TimeRange],
    ) -> Option<ReadOnlyMemChunk> {
        match self.devices.get(device_id)? {
            MemChunkGroup::NonAligned(g) => {
                let chunk = g.chunks.get(measurement)?;
                Some(chunk.snapshot(extra_deletions))
            }
            MemChunkGroup::Aligned(_) => None,
        }
    }

    /// Queries a read-only snapshot for an aligned device (optionally projecting measurements).
    pub fn query_aligned(
        &self,
        device_id: &DeviceID,
        projected_measurements: Option<&[&str]>,
        extra_deletions: &[TimeRange],
    ) -> Option<AlignedReadOnlyMemChunk> {
        match self.devices.get(device_id)? {
            MemChunkGroup::Aligned(g) => {
                Some(g.chunk().snapshot(projected_measurements, extra_deletions))
            }
            MemChunkGroup::NonAligned(_) => None,
        }
    }

    fn insert_row_for_device(
        &mut self,
        device_id: DeviceID,
        is_aligned: bool,
        time: i64,
        schemas: &[MeasurementSchema],
        values: &[Option<TsValue>],
    ) -> Result<()> {
        if is_aligned {
            let group = match self.devices.get_mut(&device_id) {
                Some(MemChunkGroup::Aligned(g)) => g,
                Some(MemChunkGroup::NonAligned(_)) => {
                    return Err(IoTDBError::status(
                        TSStatusCode::AlignedTimeseriesError,
                        format!("device '{device_id}' is non-aligned in MemTable"),
                    ));
                }
                None => {
                    let g = AlignedWritableMemChunkGroup::new(schemas.to_vec())?;
                    self.devices
                        .insert(device_id.clone(), MemChunkGroup::Aligned(g));
                    match self.devices.get_mut(&device_id).unwrap() {
                        MemChunkGroup::Aligned(g) => g,
                        _ => unreachable!(),
                    }
                }
            };
            group.chunk_mut().write_row(time, schemas, values)?;
            let non_null = values.iter().filter(|v| v.is_some()).count() as u64;
            self.total_points += non_null;
            self.update_time_bounds(time);
            Ok(())
        } else {
            let group = match self.devices.get_mut(&device_id) {
                Some(MemChunkGroup::NonAligned(g)) => g,
                Some(MemChunkGroup::Aligned(_)) => {
                    return Err(IoTDBError::status(
                        TSStatusCode::AlignedTimeseriesError,
                        format!("device '{device_id}' is aligned in MemTable"),
                    ));
                }
                None => {
                    self.devices.insert(
                        device_id.clone(),
                        MemChunkGroup::NonAligned(WritableMemChunkGroup::new()),
                    );
                    match self.devices.get_mut(&device_id).unwrap() {
                        MemChunkGroup::NonAligned(g) => g,
                        _ => unreachable!(),
                    }
                }
            };
            let written = group.write_row(time, schemas, values)?;
            self.total_points += written as u64;
            if written > 0 {
                self.update_time_bounds(time);
            }
            Ok(())
        }
    }

    fn insert_tablet_for_device(
        &mut self,
        device_id: DeviceID,
        is_aligned: bool,
        times: &[i64],
        schemas: &[MeasurementSchema],
        columns: &[Vec<Option<TsValue>>],
    ) -> Result<()> {
        if times.is_empty() {
            return Ok(());
        }
        if is_aligned {
            let group = match self.devices.get_mut(&device_id) {
                Some(MemChunkGroup::Aligned(g)) => g,
                Some(MemChunkGroup::NonAligned(_)) => {
                    return Err(IoTDBError::status(
                        TSStatusCode::AlignedTimeseriesError,
                        format!("device '{device_id}' is non-aligned in MemTable"),
                    ));
                }
                None => {
                    let g = AlignedWritableMemChunkGroup::new(schemas.to_vec())?;
                    self.devices
                        .insert(device_id.clone(), MemChunkGroup::Aligned(g));
                    match self.devices.get_mut(&device_id).unwrap() {
                        MemChunkGroup::Aligned(g) => g,
                        _ => unreachable!(),
                    }
                }
            };
            group.chunk_mut().write_tablet(times, schemas, columns)?;
            let non_null: u64 = columns
                .iter()
                .map(|c| c.iter().filter(|v| v.is_some()).count() as u64)
                .sum();
            self.total_points += non_null;
            for &t in times {
                self.update_time_bounds(t);
            }
            Ok(())
        } else {
            let group = match self.devices.get_mut(&device_id) {
                Some(MemChunkGroup::NonAligned(g)) => g,
                Some(MemChunkGroup::Aligned(_)) => {
                    return Err(IoTDBError::status(
                        TSStatusCode::AlignedTimeseriesError,
                        format!("device '{device_id}' is aligned in MemTable"),
                    ));
                }
                None => {
                    self.devices.insert(
                        device_id.clone(),
                        MemChunkGroup::NonAligned(WritableMemChunkGroup::new()),
                    );
                    match self.devices.get_mut(&device_id).unwrap() {
                        MemChunkGroup::NonAligned(g) => g,
                        _ => unreachable!(),
                    }
                }
            };
            let written = group.write_tablet(times, schemas, columns)?;
            self.total_points += written as u64;
            if written > 0 {
                for &t in times {
                    self.update_time_bounds(t);
                }
            }
            Ok(())
        }
    }
}

/// Converts a tree-model device path string (e.g. `"root.sg.d1"`) to a v4 `DeviceID`.
pub fn parse_tree_device_id(device_path: &str) -> Result<DeviceID> {
    Ok(DeviceID::StringArray(StringArrayDeviceID::from_path_str(
        device_path,
    )?))
}

fn value_to_opt_tag_string(val: &Option<TsValue>) -> Option<String> {
    match val {
        None => None,
        Some(TsValue::String(b) | TsValue::Text(b)) => Some(b.to_string_lossy().into_owned()),
        Some(other) => Some(format!("{other:?}")),
    }
}
