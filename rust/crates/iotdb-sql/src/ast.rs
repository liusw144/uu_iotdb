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

/// Target holder of a Table RBAC `GRANT` / `REVOKE` statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthHolderType {
    User,
    Role,
}

/// Scope of an object-level Table RBAC `GRANT` / `REVOKE`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AstTablePrivilegeScope {
    Any,
    Database(String),
    Table(QualifiedName),
}

/// Privilege specification in a Table RBAC `GRANT` / `REVOKE` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AstTablePrivilegeKind {
    /// Bare `GRANT ALL TO ...` / `REVOKE ALL FROM ...`.
    AllGlobal,
    /// Global/system privileges (`MANAGE_USER`, `MANAGE_ROLE`, `SYSTEM`, `SECURITY`, `AUDIT`, `MAINTAIN`).
    System(Vec<String>),
    /// Table/Database/Any object privileges (`CREATE`, `DROP`, `ALTER`, `SELECT`, `INSERT`, `DELETE`, or `ALL`).
    Object {
        privileges: Vec<String>,
        scope: AstTablePrivilegeScope,
    },
}

/// Structured Table-model RBAC statements (`RelationalSql.g4`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableAuthStatement {
    CreateUser {
        username: String,
        password: String,
    },
    DropUser {
        username: String,
    },
    AlterUserPassword {
        username: String,
        password: String,
    },
    CreateRole {
        role_name: String,
    },
    DropRole {
        role_name: String,
    },
    GrantRole {
        role_name: String,
        username: String,
    },
    RevokeRole {
        role_name: String,
        username: String,
    },
    Grant {
        privileges: AstTablePrivilegeKind,
        holder_type: AuthHolderType,
        holder_name: String,
        with_grant_option: bool,
    },
    Revoke {
        privileges: AstTablePrivilegeKind,
        holder_type: AuthHolderType,
        holder_name: String,
        grant_option_for: bool,
    },
    ListUsers {
        of_role: Option<String>,
    },
    ListRoles {
        of_user: Option<String>,
    },
    ListUserPrivileges {
        username: String,
    },
    ListRolePrivileges {
        role_name: String,
    },
}

/// Typed parameter literal supplied to `EXECUTE <name> USING ...` or `EXECUTE IMMEDIATE`.
#[derive(Debug, Clone, PartialEq)]
pub enum PreparedLiteral {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    String(String),
    Blob(Vec<u8>),
}

/// Structured AINode & AI model management SQL statements (shared by Tree & Table dialects).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AINodeStatement {
    /// `SHOW AINODES`
    ShowAINodes,
    /// `REMOVE AINODE [<node_id>]`
    RemoveAINode { node_id: Option<i32> },
    /// `SHOW AI_DEVICES`
    ShowAIDevices,
    /// `CREATE MODEL <model_id> USING URI '<uri>'`
    CreateModel { model_id: String, uri: String },
    /// `DROP MODEL <model_id>`
    DropModel { model_id: String },
    /// `SHOW MODELS [DETAILS] [<model_id>]`
    ShowModels {
        model_id: Option<String>,
        details: bool,
    },
    /// `LOAD MODEL <model_id> TO DEVICES '<d1>'[, '<d2>', ...]`
    LoadModel {
        model_id: String,
        device_ids: Vec<String>,
    },
    /// `UNLOAD MODEL <model_id> FROM DEVICES '<d1>'[, '<d2>', ...]`
    UnloadModel {
        model_id: String,
        device_ids: Vec<String>,
    },
    /// `SHOW LOADED MODELS ['<d1>'[, '<d2>', ...]]`
    ShowLoadedModels { device_ids: Vec<String> },
}

/// Top-level IoTDB 2.0.12 table-model SQL AST.
#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    Auth(TableAuthStatement),
    AINode(AINodeStatement),
    Prepare {
        name: String,
        sql: String,
    },
    ExecutePrepared {
        name: String,
        parameters: Vec<PreparedLiteral>,
    },
    ExecuteImmediate {
        sql: String,
        parameters: Vec<PreparedLiteral>,
    },
    DeallocatePrepare {
        name: String,
    },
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
