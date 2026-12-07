// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/sql/ast/Statement.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/sql/ast/CreateDB.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/sql/ast/CreateTable.java

use std::collections::BTreeMap;

use tsfile::enums::TSDataType;

/// Column category in a `CREATE TABLE` or `ALTER TABLE ADD COLUMN` definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AstColumnCategory {
    Time,
    Tag,
    Attribute,
    Field,
}

/// Column definition in `CREATE TABLE` / `ALTER TABLE ADD COLUMN`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnDefinition {
    pub name: String,
    pub data_type: Option<TSDataType>,
    pub category: AstColumnCategory,
    pub comment: Option<String>,
}

/// Qualified table name: optional database + table name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QualifiedName {
    pub database: Option<String>,
    pub name: String,
}

/// Actions for `ALTER TABLE`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AlterTableAction {
    AddColumn {
        column: ColumnDefinition,
        if_not_exists: bool,
    },
    DropColumn {
        name: String,
        if_exists: bool,
    },
    SetProperties {
        /// `None` value represents `DEFAULT` (unset property).
        properties: BTreeMap<String, Option<String>>,
    },
    RenameTable {
        new_name: String,
    },
    RenameColumn {
        old_name: String,
        new_name: String,
        if_exists: bool,
    },
    SetTableComment {
        comment: Option<String>,
    },
    SetColumnComment {
        column: String,
        comment: Option<String>,
    },
    AlterColumnDataType {
        column: String,
        data_type: TSDataType,
        if_exists: bool,
    },
}

/// Top-level IoTDB 2.0.12 table-model SQL AST.
#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    CreateDB {
        name: String,
        if_not_exists: bool,
        properties: BTreeMap<String, Option<String>>,
    },
    AlterDB {
        name: String,
        if_exists: bool,
        properties: BTreeMap<String, Option<String>>,
    },
    DropDB {
        name: String,
        if_exists: bool,
    },
    ShowDB {
        details: bool,
    },
    CountDB,
    ShowCreateDB {
        name: String,
    },
    Use {
        database: String,
    },
    CreateTable {
        target: QualifiedName,
        if_not_exists: bool,
        columns: Vec<ColumnDefinition>,
        comment: Option<String>,
        properties: BTreeMap<String, Option<String>>,
    },
    AlterTable {
        target: QualifiedName,
        if_exists: bool,
        action: AlterTableAction,
    },
    DropTable {
        target: QualifiedName,
        if_exists: bool,
    },
    ShowTables {
        database: Option<String>,
        details: bool,
    },
    DescribeTable {
        target: QualifiedName,
        details: bool,
    },
    ShowCreateTable {
        target: QualifiedName,
    },
    ShowDevices {
        target: QualifiedName,
        where_clause: Option<String>,
        limit: Option<i64>,
        offset: Option<i64>,
    },
    CountDevices {
        target: QualifiedName,
        where_clause: Option<String>,
    },
    ShowVersion,
    ShowCurrentSqlDialect,
    ShowCurrentDatabase,
    ShowCurrentUser,
    ShowCurrentTimestamp,
    ShowQueries,
    ShowVariables,
    ShowCluster,
    Flush {
        database: Option<String>,
    },
    Explain {
        analyze: bool,
        statement: Box<Statement>,
    },
    Query(Box<sqlparser::ast::Query>),
    Insert(Box<sqlparser::ast::Insert>),
    Update(Box<sqlparser::ast::Statement>),
    Delete(Box<sqlparser::ast::Delete>),
    /// Other valid SQL statements parsed by `sqlparser-rs`.
    SqlParser(Box<sqlparser::ast::Statement>),
    /// IoTDB-specific operational/admin/security/pipe/view/TVF statements recognized by grammar.
    IoTDBAdmin {
        kind: String,
        raw: String,
    },
}
