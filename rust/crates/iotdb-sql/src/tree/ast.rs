// Ported from: iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/statement/

/// Literal value in a tree-model `INSERT` statement.
#[derive(Debug, Clone, PartialEq)]
pub enum TreeLiteral {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    /// Unquoted identifier / expression token (e.g. `now()`, `NaN`, `Infinity`, date string).
    Raw(String),
}

/// Measurement definition inside `CREATE ALIGNED TIMESERIES`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlignedMeasurementDef {
    pub name: String,
    pub alias: Option<String>,
    pub data_type: String,
    pub encoding: Option<String>,
    pub compressor: Option<String>,
    pub tags: Vec<(String, String)>,
    pub attributes: Vec<(String, String)>,
}

/// Mutation action in `ALTER TIMESERIES`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TreeAlterTimeseriesOp {
    Rename {
        old_key: String,
        new_key: String,
    },
    Set(Vec<(String, String)>),
    Drop(Vec<String>),
    AddTags(Vec<(String, String)>),
    AddAttributes(Vec<(String, String)>),
    Upsert {
        alias: Option<String>,
        tags: Vec<(String, String)>,
        attributes: Vec<(String, String)>,
    },
}

/// Single projection item in a tree-model `SELECT` clause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreeSelectItem {
    pub expr: String,
    pub alias: Option<String>,
}

/// Structured AST for tree-model `SELECT` queries.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TreeSelectStatement {
    pub is_last: bool,
    pub select_items: Vec<TreeSelectItem>,
    pub into_clause: Option<String>,
    pub from_paths: Vec<String>,
    pub where_clause: Option<String>,
    pub group_by: Option<String>,
    pub having: Option<String>,
    pub fill: Option<String>,
    pub order_by: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
    pub slimit: Option<i64>,
    pub soffset: Option<i64>,
    pub align_by_device: bool,
    pub disable_align: bool,
}

/// Top-level Apache IoTDB 2.0.12 tree-model SQL statement AST.
#[derive(Debug, Clone, PartialEq)]
pub enum TreeStatement {
    CreateDatabase {
        path: String,
        if_not_exists: bool,
        props: Vec<(String, String)>,
    },
    DeleteDatabase {
        patterns: Vec<String>,
    },
    SetTtl {
        path: String,
        ttl: String,
    },
    UnsetTtl {
        path: String,
    },
    CreateTimeseries {
        path: String,
        alias: Option<String>,
        data_type: String,
        encoding: Option<String>,
        compressor: Option<String>,
        props: Vec<(String, String)>,
        tags: Vec<(String, String)>,
        attributes: Vec<(String, String)>,
    },
    CreateAlignedTimeseries {
        device_path: String,
        measurements: Vec<AlignedMeasurementDef>,
    },
    DeleteTimeseries {
        patterns: Vec<String>,
    },
    AlterTimeseries {
        path: String,
        op: TreeAlterTimeseriesOp,
    },
    Insert {
        device_path: String,
        is_aligned: bool,
        columns: Vec<String>,
        rows: Vec<Vec<TreeLiteral>>,
    },
    DeleteData {
        paths: Vec<String>,
        where_clause: Option<String>,
    },
    Select(TreeSelectStatement),
    ShowDatabases {
        pattern: Option<String>,
        detailed: bool,
    },
    ShowTimeseries {
        pattern: Option<String>,
        latest: bool,
        where_clause: Option<String>,
        limit: Option<i64>,
        offset: Option<i64>,
    },
    ShowDevices {
        pattern: Option<String>,
        with_database: bool,
        where_clause: Option<String>,
        limit: Option<i64>,
        offset: Option<i64>,
    },
    CountDatabases {
        pattern: Option<String>,
    },
    CountTimeseries {
        pattern: Option<String>,
        group_by_level: Option<usize>,
        where_clause: Option<String>,
    },
    CountDevices {
        pattern: Option<String>,
    },
    CountNodes {
        pattern: String,
        level: usize,
    },
    ShowChildPaths {
        pattern: Option<String>,
    },
    ShowChildNodes {
        pattern: Option<String>,
    },
    ShowVersion,
    ShowGeneric {
        kind: String,
        rest: String,
    },
    Flush {
        paths: Vec<String>,
        on_cluster: Option<bool>,
    },
    Explain {
        analyze: bool,
        inner: Box<TreeStatement>,
    },
    AdminCommand {
        verb: String,
        rest: String,
    },
}
