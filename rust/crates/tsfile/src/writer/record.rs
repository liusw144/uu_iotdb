// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/write/record/TSRecord.java#TSRecord
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/write/record/Tablet.java#Tablet

use crate::enums::ColumnCategory;
use crate::error::{Result, TsFileError};
use crate::metadata::{MeasurementSchema, TableSchema};
use crate::reader::TsValue;

/// Single-timestamp row for a device (`TSRecord.java`).
#[derive(Debug, Clone, PartialEq)]
pub struct TsRecord {
    pub time: i64,
    pub device_id: String,
    pub points: Vec<(String, TsValue)>,
}

impl TsRecord {
    pub fn new(time: i64, device_id: impl Into<String>) -> Self {
        Self {
            time,
            device_id: device_id.into(),
            points: Vec::new(),
        }
    }

    pub fn add_point(mut self, measurement: impl Into<String>, value: TsValue) -> Self {
        self.points.push((measurement.into(), value));
        self
    }

    pub fn push_point(&mut self, measurement: impl Into<String>, value: TsValue) {
        self.points.push((measurement.into(), value));
    }
}

/// Columnar batch of rows for tree-model (`device_id`) or table-model (`table_name`) writes (`Tablet.java`).
#[derive(Debug, Clone, PartialEq)]
pub struct Tablet {
    pub insert_target_name: String,
    pub schemas: Vec<MeasurementSchema>,
    pub column_categories: Vec<ColumnCategory>,
    pub timestamps: Vec<i64>,
    pub columns: Vec<Vec<Option<TsValue>>>,
}

impl Tablet {
    /// Creates a tree-model tablet targeting a device (all columns are `ColumnCategory::Field`).
    pub fn new_tree(device_id: impl Into<String>, schemas: Vec<MeasurementSchema>) -> Self {
        let col_count = schemas.len();
        Self {
            insert_target_name: device_id.into(),
            schemas,
            column_categories: vec![ColumnCategory::Field; col_count],
            timestamps: Vec::new(),
            columns: (0..col_count).map(|_| Vec::new()).collect(),
        }
    }

    /// Creates a table-model tablet targeting a table (`TableSchema`).
    pub fn new_table(table_schema: &TableSchema) -> Self {
        let col_count = table_schema.column_schemas.len();
        Self {
            insert_target_name: table_schema.table_name.clone(),
            schemas: table_schema.column_schemas.clone(),
            column_categories: table_schema.column_categories.clone(),
            timestamps: Vec::new(),
            columns: (0..col_count).map(|_| Vec::new()).collect(),
        }
    }

    /// Creates a tablet with explicit schemas and categories.
    pub fn new_with_categories(
        target_name: impl Into<String>,
        schemas: Vec<MeasurementSchema>,
        column_categories: Vec<ColumnCategory>,
    ) -> Result<Self> {
        if schemas.len() != column_categories.len() {
            return Err(TsFileError::InvalidArgument(format!(
                "schemas len ({}) != column_categories len ({})",
                schemas.len(),
                column_categories.len()
            )));
        }
        let col_count = schemas.len();
        Ok(Self {
            insert_target_name: target_name.into(),
            schemas,
            column_categories,
            timestamps: Vec::new(),
            columns: (0..col_count).map(|_| Vec::new()).collect(),
        })
    }

    #[inline]
    pub fn row_count(&self) -> usize {
        self.timestamps.len()
    }

    #[inline]
    pub fn col_count(&self) -> usize {
        self.schemas.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.timestamps.is_empty()
    }

    /// Appends one row with `values.len() == self.col_count()`.
    pub fn add_row(&mut self, timestamp: i64, values: Vec<Option<TsValue>>) -> Result<()> {
        if values.len() != self.schemas.len() {
            return Err(TsFileError::InvalidArgument(format!(
                "row value count ({}) does not match tablet column count ({})",
                values.len(),
                self.schemas.len()
            )));
        }
        self.timestamps.push(timestamp);
        for (c, v) in values.into_iter().enumerate() {
            self.columns[c].push(v);
        }
        Ok(())
    }

    /// Resets row data while keeping schema metadata.
    pub fn reset(&mut self) {
        self.timestamps.clear();
        for col in &mut self.columns {
            col.clear();
        }
    }
}
