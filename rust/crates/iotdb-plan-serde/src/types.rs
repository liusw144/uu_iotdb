// Ported from:
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/queryengine/plan/planner/plan/node/PlanNodeType.java#PlanNodeType
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/schema/table/column/TsTableColumnCategory.java#TsTableColumnCategory
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/planner/plan/node/write/*.java

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;

/// Write-path `PlanNodeType` discriminants (`PlanNodeType.java`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i16)]
pub enum PlanNodeType {
    InsertTablet = 13,
    InsertRow = 14,
    InsertRows = 15,
    InsertRowsOfOneDevice = 16,
    InsertMultiTablets = 17,
    DeleteData = 44,
    RelationalInsertTablet = 2000,
    RelationalInsertRow = 2001,
    RelationalInsertRows = 2002,
    RelationalDeleteData = 2003,
}

impl PlanNodeType {
    #[inline]
    pub const fn code(self) -> i16 {
        self as i16
    }

    pub fn from_code(code: i16) -> Result<Self> {
        match code {
            13 => Ok(Self::InsertTablet),
            14 => Ok(Self::InsertRow),
            15 => Ok(Self::InsertRows),
            16 => Ok(Self::InsertRowsOfOneDevice),
            17 => Ok(Self::InsertMultiTablets),
            44 => Ok(Self::DeleteData),
            2000 => Ok(Self::RelationalInsertTablet),
            2001 => Ok(Self::RelationalInsertRow),
            2002 => Ok(Self::RelationalInsertRows),
            2003 => Ok(Self::RelationalDeleteData),
            other => Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("unsupported write PlanNodeType code: {other}"),
            )),
        }
    }
}

/// Table-model column category wire byte (`TsTableColumnCategory.java`).
/// Note: byte values differ from TsFile's `ColumnCategory`!
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum TsTableColumnCategory {
    Tag = 0,
    Attribute = 1,
    Time = 2,
    Field = 3,
}

impl TsTableColumnCategory {
    #[inline]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    pub fn from_u8(b: u8) -> Result<Self> {
        match b {
            0 => Ok(Self::Tag),
            1 => Ok(Self::Attribute),
            2 => Ok(Self::Time),
            3 => Ok(Self::Field),
            other => Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("invalid TsTableColumnCategory byte: {other}"),
            )),
        }
    }
}

/// Tree-model `InsertRowNode` (`InsertRowNode.java`).
#[derive(Debug, Clone, PartialEq)]
pub struct InsertRowNode {
    pub plan_node_id: String,
    pub search_index: i64,
    pub time: i64,
    pub device_path: String,
    pub schemas: Vec<MeasurementSchema>,
    pub values: Vec<Option<TsValue>>,
    pub is_aligned: bool,
}

/// Tree-model `InsertTabletNode` (`InsertTabletNode.java`).
#[derive(Debug, Clone, PartialEq)]
pub struct InsertTabletNode {
    pub plan_node_id: String,
    pub search_index: i64,
    pub device_path: String,
    pub schemas: Vec<MeasurementSchema>,
    pub times: Vec<i64>,
    /// Column-major values (`columns.len() == schemas.len()`, `columns[c].len() == times.len()`).
    pub columns: Vec<Vec<Option<TsValue>>>,
    pub is_aligned: bool,
}

/// Tree-model `InsertRowsNode` (`InsertRowsNode.java`).
#[derive(Debug, Clone, PartialEq)]
pub struct InsertRowsNode {
    pub plan_node_id: String,
    pub search_index: i64,
    pub rows: Vec<InsertRowNode>,
}

/// Table-model `RelationalInsertRowNode` (`RelationalInsertRowNode.java`).
#[derive(Debug, Clone, PartialEq)]
pub struct RelationalInsertRowNode {
    pub inner: InsertRowNode,
    pub column_categories: Vec<TsTableColumnCategory>,
}

/// Table-model `RelationalInsertTabletNode` (`RelationalInsertTabletNode.java`).
#[derive(Debug, Clone, PartialEq)]
pub struct RelationalInsertTabletNode {
    pub inner: InsertTabletNode,
    pub column_categories: Vec<TsTableColumnCategory>,
}

/// Table-model `RelationalInsertRowsNode` (`RelationalInsertRowsNode.java`).
#[derive(Debug, Clone, PartialEq)]
pub struct RelationalInsertRowsNode {
    pub plan_node_id: String,
    pub search_index: i64,
    pub rows: Vec<RelationalInsertRowNode>,
}

/// Tree-model `DeleteDataNode` (`DeleteDataNode.java`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteDataNode {
    pub plan_node_id: String,
    pub search_index: i64,
    pub paths: Vec<String>,
    pub start_time: i64,
    pub end_time: i64,
}

/// Unified write-path `PlanNode` enum.
#[derive(Debug, Clone, PartialEq)]
pub enum WritePlanNode {
    InsertRow(InsertRowNode),
    InsertTablet(InsertTabletNode),
    InsertRows(InsertRowsNode),
    RelationalInsertRow(RelationalInsertRowNode),
    RelationalInsertTablet(RelationalInsertTabletNode),
    RelationalInsertRows(RelationalInsertRowsNode),
    DeleteData(DeleteDataNode),
}

impl WritePlanNode {
    pub const fn node_type(&self) -> PlanNodeType {
        match self {
            Self::InsertRow(_) => PlanNodeType::InsertRow,
            Self::InsertTablet(_) => PlanNodeType::InsertTablet,
            Self::InsertRows(_) => PlanNodeType::InsertRows,
            Self::RelationalInsertRow(_) => PlanNodeType::RelationalInsertRow,
            Self::RelationalInsertTablet(_) => PlanNodeType::RelationalInsertTablet,
            Self::RelationalInsertRows(_) => PlanNodeType::RelationalInsertRows,
            Self::DeleteData(_) => PlanNodeType::DeleteData,
        }
    }
}
