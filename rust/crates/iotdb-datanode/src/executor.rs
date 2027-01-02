// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/execution/config/metadata/relational/*.java
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/schema/column/ColumnHeaderConstant.java

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use iotdb_common::{IoTDBError, Result, TSStatusCode, IOTDB_VERSION};
use iotdb_plan_serde::{DeleteDataNode, WritePlanNode};
use iotdb_query::{
    execute_query_sql_with_options, explain_query_sql_with_options, ForecastBackend,
    IoTDBTableProvider, QueryColumnCategory, QueryColumnSpec, QueryDeviceSpec, QueryExecOptions,
    TvfExecConfig, TvfRegistry,
};

/// Default per-table OOM row cap for Table-model SQL scans (overridable via `QueryExecOptions`).
pub const DEFAULT_MAX_SCAN_ROWS: usize = 2_000_000;
use iotdb_sql::{
    AlterTableAction, AstColumnCategory, AstTablePrivilegeKind, AstTablePrivilegeScope,
    AuthHolderType, ColumnDefinition, QualifiedName, Statement, TableAuthStatement,
};
use iotdb_thrift::client::TsExecuteStatementResp;
use iotdb_thrift::common::TsStatus;
use sqlparser::ast::{
    BinaryOperator, Delete, Expr as SpExpr, FromTable, Query as SpQuery, SetExpr,
    Statement as SpStatement, TableFactor, UnaryOperator, Value as SpValue,
};
use tsfile::device_id::{DeviceID, StringArrayDeviceID};
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

use crate::auth::{
    Authorizer, PrivilegeSet, SystemPrivilege, TablePrivilege, TableScope, SUPER_USER,
};
use crate::catalog::{
    normalize_ident, Catalog, ColumnCategory, ColumnSchema, TableMeta, INFORMATION_SCHEMA_DB,
};
use crate::guard::AuditLogger;
use crate::ops_sql::try_execute_table_ops_sql;
use crate::prepared::{bind_prepared_sql, prepare_sql_template};
use crate::session::{ClientSession, SessionManager, SqlDialect};
use crate::storage_engine::StorageEngine;
use crate::template_view::{expand_table_views_in_sql, try_execute_table_view_ddl};
use crate::tsblock::{TsBlock, TsColumn};
use crate::write::execute_insert_sql;

/// Execute a single SQL statement in the standalone Rust DataNode (without RBAC checks;
/// retained for backwards compatibility with unit tests).
pub fn execute_statement(
    sql: &str,
    session_id: i64,
    statement_id: i64,
    sessions: &SessionManager,
    catalog: &Catalog,
    storage: &StorageEngine,
) -> TsExecuteStatementResp {
    execute_statement_with_auth(
        sql,
        session_id,
        statement_id,
        sessions,
        catalog,
        storage,
        None,
        None,
    )
}

/// Execute a single Table-model SQL statement with full RBAC enforcement and audit logging.
#[allow(clippy::too_many_arguments)]
pub fn execute_statement_with_auth(
    sql: &str,
    session_id: i64,
    statement_id: i64,
    sessions: &SessionManager,
    catalog: &Catalog,
    storage: &StorageEngine,
    auth: Option<&Authorizer>,
    audit: Option<&AuditLogger>,
) -> TsExecuteStatementResp {
    execute_statement_with_forecast_backend(
        sql,
        session_id,
        statement_id,
        sessions,
        catalog,
        storage,
        auth,
        audit,
        None,
    )
}

/// Execute a single Table-model SQL statement with RBAC enforcement, audit logging, and an
/// optional [`ForecastBackend`] for Table `FORECAST(...)` TVF execution.
#[allow(clippy::too_many_arguments)]
pub fn execute_statement_with_forecast_backend(
    sql: &str,
    session_id: i64,
    statement_id: i64,
    sessions: &SessionManager,
    catalog: &Catalog,
    storage: &StorageEngine,
    auth: Option<&Authorizer>,
    audit: Option<&AuditLogger>,
    forecast_backend: Option<Arc<dyn ForecastBackend>>,
) -> TsExecuteStatementResp {
    execute_statement_with_options(
        sql,
        session_id,
        statement_id,
        sessions,
        catalog,
        storage,
        auth,
        audit,
        forecast_backend,
        QueryExecOptions::default(),
    )
}

/// Execute a single Table-model SQL statement with full RBAC, audit logging, optional
/// [`ForecastBackend`], and explicit [`QueryExecOptions`] (memory budget, cancellation flag,
/// and `max_scan_rows` OOM guard).
#[allow(clippy::too_many_arguments)]
pub fn execute_statement_with_options(
    sql: &str,
    session_id: i64,
    statement_id: i64,
    sessions: &SessionManager,
    catalog: &Catalog,
    storage: &StorageEngine,
    auth: Option<&Authorizer>,
    audit: Option<&AuditLogger>,
    forecast_backend: Option<Arc<dyn ForecastBackend>>,
    query_options: QueryExecOptions,
) -> TsExecuteStatementResp {
    let Some(session) = sessions.get_session(session_id) else {
        return err_resp(
            TSStatusCode::NotLogin,
            format!("session {session_id} is not logged in"),
        );
    };
    let is_table = session.sql_dialect == SqlDialect::Table;

    let stmt = match iotdb_sql::parse_sql(sql) {
        Ok(s) => s,
        Err(e) => return err_resp(e.status_code(), e.to_string()),
    };

    let is_auth_stmt = matches!(stmt, Statement::Auth(_));
    match exec_ast(
        sql,
        stmt,
        &session,
        statement_id,
        sessions,
        catalog,
        storage,
        auth,
        audit,
        is_table,
        forecast_backend,
        query_options,
    ) {
        Ok(resp) => {
            if is_auth_stmt {
                if let Some(aud) = audit {
                    aud.record(
                        &session.username,
                        "TABLE_RBAC",
                        sql,
                        TSStatusCode::SuccessStatus,
                    );
                }
            }
            resp
        }
        Err(e) => {
            if let Some(aud) = audit {
                if is_auth_stmt || e.status_code() == TSStatusCode::NoPermission {
                    aud.record(
                        &session.username,
                        if is_auth_stmt {
                            "TABLE_RBAC"
                        } else {
                            "TABLE_AUTH_DENIED"
                        },
                        sql,
                        e.status_code(),
                    );
                }
            }
            err_resp(e.status_code(), e.to_string())
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn exec_ast(
    raw_sql: &str,
    stmt: Statement,
    session: &ClientSession,
    statement_id: i64,
    sessions: &SessionManager,
    catalog: &Catalog,
    storage: &StorageEngine,
    auth: Option<&Authorizer>,
    audit: Option<&AuditLogger>,
    is_table: bool,
    forecast_backend: Option<Arc<dyn ForecastBackend>>,
    query_options: QueryExecOptions,
) -> Result<TsExecuteStatementResp> {
    let user = session.username.as_str();
    match stmt {
        Statement::Auth(auth_stmt) => {
            let authorizer = auth.ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::UnsupportedOperation,
                    "RBAC authorizer is not configured on this executor",
                )
            })?;
            execute_table_auth_stmt(auth_stmt, session, statement_id, authorizer, is_table)
        }
        Statement::AINode(_) => Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            "AINode management SQL must be executed via ClientRpcServer or RestServer",
        )),
        Statement::Prepare { name, sql } => {
            let param_count = prepare_sql_template(&sql)?;
            sessions.register_prepared_statement(session.session_id, &name, sql, param_count)?;
            Ok(ok_ddl_resp(is_table))
        }
        Statement::ExecutePrepared { name, parameters } => {
            let entry = sessions.get_prepared_statement(session.session_id, &name)?;
            let bound_sql = bind_prepared_sql(&entry.sql, &parameters)?;
            Ok(execute_statement_with_forecast_backend(
                &bound_sql,
                session.session_id,
                statement_id,
                sessions,
                catalog,
                storage,
                auth,
                audit,
                forecast_backend,
            ))
        }
        Statement::ExecuteImmediate { sql, parameters } => {
            let bound_sql = bind_prepared_sql(&sql, &parameters)?;
            Ok(execute_statement_with_forecast_backend(
                &bound_sql,
                session.session_id,
                statement_id,
                sessions,
                catalog,
                storage,
                auth,
                audit,
                forecast_backend,
            ))
        }
        Statement::DeallocatePrepare { name } => {
            sessions.deallocate_prepared_statement(session.session_id, &name)?;
            Ok(ok_ddl_resp(is_table))
        }
        Statement::ShowVersion => build_query_resp(
            statement_id,
            is_table,
            vec![
                ("Version", TSDataType::Text),
                ("BuildInfo", TSDataType::Text),
            ],
            vec![
                vec![Some(text_val(IOTDB_VERSION))],
                vec![Some(text_val(&format!("iotdb-rust-{IOTDB_VERSION}")))],
            ],
        ),
        Statement::ShowCurrentSqlDialect => build_query_resp(
            statement_id,
            is_table,
            vec![("CurrentSqlDialect", TSDataType::String)],
            vec![vec![Some(string_val(session.sql_dialect.as_str()))]],
        ),
        Statement::ShowCurrentDatabase => build_query_resp(
            statement_id,
            is_table,
            vec![("CurrentDatabase", TSDataType::String)],
            vec![vec![session.database.as_deref().map(string_val)]],
        ),
        Statement::ShowCurrentUser => build_query_resp(
            statement_id,
            is_table,
            vec![("CurrentUser", TSDataType::String)],
            vec![vec![Some(string_val(&session.username))]],
        ),
        Statement::ShowCurrentTimestamp => {
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0);
            build_query_resp(
                statement_id,
                is_table,
                vec![("CurrentTimestamp", TSDataType::Timestamp)],
                vec![vec![Some(TsValue::Timestamp(now_ms))]],
            )
        }
        Statement::CreateDB {
            name,
            if_not_exists,
            properties,
        } => {
            if let Some(a) = auth {
                check_db_privilege_or_manage(
                    a,
                    user,
                    &normalize_ident(&name),
                    TablePrivilege::Create,
                )?;
            }
            let props = unwrap_create_properties(properties);
            catalog.create_database(&name, if_not_exists, props)?;
            Ok(ok_ddl_resp(is_table))
        }
        Statement::AlterDB {
            name,
            if_exists,
            properties,
        } => {
            if let Some(a) = auth {
                check_db_privilege_or_manage(
                    a,
                    user,
                    &normalize_ident(&name),
                    TablePrivilege::Alter,
                )?;
            }
            catalog.alter_database_set_properties(&name, if_exists, properties)?;
            Ok(ok_ddl_resp(is_table))
        }
        Statement::DropDB { name, if_exists } => {
            if let Some(a) = auth {
                check_db_privilege_or_manage(
                    a,
                    user,
                    &normalize_ident(&name),
                    TablePrivilege::Drop,
                )?;
            }
            catalog.drop_database(&name, if_exists)?;
            storage.drop_database_region(&name);
            if session
                .database
                .as_deref()
                .is_some_and(|d| d == normalize_ident(&name))
            {
                let _ = sessions.set_database(session.session_id, None);
            }
            Ok(ok_ddl_resp(is_table))
        }
        Statement::Use { database } => {
            let norm = normalize_ident(&database);
            if !catalog.database_exists(&norm) {
                return Err(IoTDBError::status(
                    TSStatusCode::DatabaseNotExist,
                    format!("Unknown database {norm}"),
                ));
            }
            if let Some(a) = auth {
                if !a.has_any_table_privilege_in_db(user, &norm)? {
                    return Err(IoTDBError::status(
                        TSStatusCode::NoPermission,
                        format!("No permissions to access database '{norm}'"),
                    ));
                }
            }
            sessions.set_database(session.session_id, Some(norm.clone()))?;
            let mut resp = ok_ddl_resp(is_table);
            resp.database = Some(norm.into());
            Ok(resp)
        }
        Statement::ShowDB { details } => {
            let mut dbs = catalog.list_databases();
            if let Some(a) = auth {
                let mut visible = Vec::with_capacity(dbs.len());
                for db in dbs {
                    if a.has_any_table_privilege_in_db(user, &db.name)? {
                        visible.push(db);
                    }
                }
                dbs = visible;
            }
            if !details {
                let mut col_db = Vec::with_capacity(dbs.len());
                let mut col_ttl = Vec::with_capacity(dbs.len());
                let mut col_srf = Vec::with_capacity(dbs.len());
                let mut col_drf = Vec::with_capacity(dbs.len());
                let mut col_tpi = Vec::with_capacity(dbs.len());
                for db in dbs {
                    col_db.push(Some(text_val(&db.name)));
                    if db.is_system {
                        col_ttl.push(Some(text_val("INF")));
                        col_srf.push(None);
                        col_drf.push(None);
                        col_tpi.push(None);
                    } else {
                        col_ttl.push(Some(text_val(&db.ttl_display())));
                        col_srf.push(Some(TsValue::Int32(db.schema_replication_factor)));
                        col_drf.push(Some(TsValue::Int32(db.data_replication_factor)));
                        col_tpi.push(Some(TsValue::Int64(db.time_partition_interval_ms)));
                    }
                }
                build_query_resp(
                    statement_id,
                    is_table,
                    vec![
                        ("Database", TSDataType::Text),
                        ("TTL(ms)", TSDataType::Text),
                        ("SchemaReplicationFactor", TSDataType::Int32),
                        ("DataReplicationFactor", TSDataType::Int32),
                        ("TimePartitionInterval", TSDataType::Int64),
                    ],
                    vec![col_db, col_ttl, col_srf, col_drf, col_tpi],
                )
            } else {
                let mut col_db = Vec::with_capacity(dbs.len());
                let mut col_ttl = Vec::with_capacity(dbs.len());
                let mut col_srf = Vec::with_capacity(dbs.len());
                let mut col_drf = Vec::with_capacity(dbs.len());
                let mut col_tpi = Vec::with_capacity(dbs.len());
                let mut col_srg = Vec::with_capacity(dbs.len());
                let mut col_msrg = Vec::with_capacity(dbs.len());
                let mut col_drg = Vec::with_capacity(dbs.len());
                let mut col_mdrg = Vec::with_capacity(dbs.len());
                let mut col_nlc = Vec::with_capacity(dbs.len());
                for db in dbs {
                    col_db.push(Some(text_val(&db.name)));
                    if db.is_system {
                        col_ttl.push(Some(text_val("INF")));
                        col_srf.push(None);
                        col_drf.push(None);
                        col_tpi.push(None);
                        col_srg.push(None);
                        col_msrg.push(None);
                        col_drg.push(None);
                        col_mdrg.push(None);
                        col_nlc.push(None);
                    } else {
                        col_ttl.push(Some(text_val(&db.ttl_display())));
                        col_srf.push(Some(TsValue::Int32(db.schema_replication_factor)));
                        col_drf.push(Some(TsValue::Int32(db.data_replication_factor)));
                        col_tpi.push(Some(TsValue::Int64(db.time_partition_interval_ms)));
                        col_srg.push(Some(TsValue::Int32(db.schema_region_group_num)));
                        col_msrg.push(Some(TsValue::Int32(db.schema_region_group_num)));
                        col_drg.push(Some(TsValue::Int32(db.data_region_group_num)));
                        col_mdrg.push(Some(TsValue::Int32(db.data_region_group_num)));
                        let nlc = db
                            .properties
                            .get("need_last_cache")
                            .map(|v| !v.eq_ignore_ascii_case("false"))
                            .unwrap_or(true);
                        col_nlc.push(Some(TsValue::Boolean(nlc)));
                    }
                }
                build_query_resp(
                    statement_id,
                    is_table,
                    vec![
                        ("Database", TSDataType::Text),
                        ("TTL(ms)", TSDataType::Text),
                        ("SchemaReplicationFactor", TSDataType::Int32),
                        ("DataReplicationFactor", TSDataType::Int32),
                        ("TimePartitionInterval", TSDataType::Int64),
                        ("SchemaRegionGroupNum", TSDataType::Int32),
                        ("MaxSchemaRegionGroupNum", TSDataType::Int32),
                        ("DataRegionGroupNum", TSDataType::Int32),
                        ("MaxDataRegionGroupNum", TSDataType::Int32),
                        ("NeedLastCache", TSDataType::Boolean),
                    ],
                    vec![
                        col_db, col_ttl, col_srf, col_drf, col_tpi, col_srg, col_msrg, col_drg,
                        col_mdrg, col_nlc,
                    ],
                )
            }
        }
        Statement::CountDB => {
            let dbs = catalog.list_databases();
            let count = if let Some(a) = auth {
                let mut n = 0i64;
                for db in dbs {
                    if a.has_any_table_privilege_in_db(user, &db.name)? {
                        n += 1;
                    }
                }
                n
            } else {
                dbs.len() as i64
            };
            build_query_resp(
                statement_id,
                is_table,
                vec![("count(database)", TSDataType::Int64)],
                vec![vec![Some(TsValue::Int64(count))]],
            )
        }
        Statement::ShowCreateDB { name } => {
            let norm = normalize_ident(&name);
            if let Some(a) = auth {
                if !a.has_any_table_privilege_in_db(user, &norm)? {
                    return Err(IoTDBError::status(
                        TSStatusCode::NoPermission,
                        format!("No permissions to inspect database '{norm}'"),
                    ));
                }
            }
            let db = catalog.get_database(&name).ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::DatabaseNotExist,
                    format!("Database {} doesn't exist", normalize_ident(&name)),
                )
            })?;
            let create_sql = format!(
                "CREATE DATABASE \"{}\" WITH (ttl='{}', time_partition_interval={})",
                db.name,
                db.ttl_display(),
                db.time_partition_interval_ms
            );
            build_query_resp(
                statement_id,
                is_table,
                vec![
                    ("Database", TSDataType::Text),
                    ("Create Database", TSDataType::Text),
                ],
                vec![
                    vec![Some(text_val(&db.name))],
                    vec![Some(text_val(&create_sql))],
                ],
            )
        }
        Statement::CreateTable {
            target,
            if_not_exists,
            columns,
            comment,
            properties,
        } => {
            let db = resolve_database(&target.database, session)?;
            let tbl_norm = normalize_ident(&target.name);
            if let Some(a) = auth {
                a.check_table_privilege(user, &db, Some(&tbl_norm), TablePrivilege::Create)?;
            }
            let col_schemas = columns
                .into_iter()
                .map(ast_col_to_schema)
                .collect::<Result<Vec<_>>>()?;
            let props = unwrap_create_properties(properties);
            catalog.create_table(
                &db,
                &target.name,
                col_schemas,
                props,
                comment,
                if_not_exists,
            )?;
            Ok(ok_ddl_resp(is_table))
        }
        Statement::DropTable { target, if_exists } => {
            let db = resolve_database(&target.database, session)?;
            let tbl_norm = normalize_ident(&target.name);
            if let Some(a) = auth {
                a.check_table_privilege(user, &db, Some(&tbl_norm), TablePrivilege::Drop)?;
            }
            // Capture existing devices & DB metadata BEFORE dropping from catalog so we can
            // purge underlying DataRegion MemTable/TsFile data and prevent zombie resurrection
            // if a table with the same name is recreated later.
            let db_meta = catalog.get_database(&db);
            let existed = catalog.get_table(&db, &tbl_norm).is_some();
            let old_devices = if existed {
                catalog.list_devices(&db, &tbl_norm).unwrap_or_default()
            } else {
                Vec::new()
            };
            catalog.drop_table(&db, &target.name, if_exists)?;
            if existed {
                if let Some(ref dbm) = db_meta {
                    let mut paths: Vec<String> = old_devices
                        .into_iter()
                        .map(|d| format!("{}.*", d.device_id))
                        .collect();
                    paths.push(format!("{tbl_norm}.**"));
                    let del_node = DeleteDataNode {
                        plan_node_id: "0".to_string(),
                        search_index: 0,
                        paths,
                        start_time: i64::MIN,
                        end_time: i64::MAX,
                    };
                    let region = storage.get_or_open_region(dbm)?;
                    region.lock().write(&WritePlanNode::DeleteData(del_node))?;
                }
            }
            Ok(ok_ddl_resp(is_table))
        }
        Statement::AlterTable {
            target,
            if_exists,
            action,
        } => {
            let db = resolve_database(&target.database, session)?;
            let tbl_norm = normalize_ident(&target.name);
            if let Some(a) = auth {
                a.check_table_privilege(user, &db, Some(&tbl_norm), TablePrivilege::Alter)?;
            }
            match action {
                AlterTableAction::AddColumn {
                    column,
                    if_not_exists,
                } => {
                    let schema = ast_col_to_schema(column)?;
                    catalog.alter_table_add_column(
                        &db,
                        &target.name,
                        schema,
                        if_exists,
                        if_not_exists,
                    )?;
                }
                AlterTableAction::DropColumn {
                    name,
                    if_exists: col_if_exists,
                } => {
                    catalog.alter_table_drop_column(
                        &db,
                        &target.name,
                        &name,
                        if_exists,
                        col_if_exists,
                    )?;
                }
                AlterTableAction::SetProperties { properties } => {
                    catalog.alter_table_set_properties(&db, &target.name, properties, if_exists)?;
                }
                other => {
                    return Err(IoTDBError::status(
                        TSStatusCode::UnsupportedOperation,
                        format!("ALTER TABLE action not yet implemented: {other:?}"),
                    ));
                }
            }
            Ok(ok_ddl_resp(is_table))
        }
        Statement::ShowTables { database, details } => {
            let db = resolve_database(&database, session)?;
            if let Some(a) = auth {
                if !a.has_any_table_privilege_in_db(user, &db)? {
                    return Err(IoTDBError::status(
                        TSStatusCode::NoPermission,
                        format!("No permissions to list tables in database '{db}'"),
                    ));
                }
            }
            let mut tables = if db == INFORMATION_SCHEMA_DB {
                information_schema_tables()
            } else {
                catalog.list_tables(&db)?
            };
            if let Some(a) = auth {
                let mut visible = Vec::with_capacity(tables.len());
                for t in tables {
                    if a.has_any_table_privilege_on_table(user, &db, &t.name)? {
                        visible.push(t);
                    }
                }
                tables = visible;
            }
            if !details {
                let mut col_name = Vec::with_capacity(tables.len());
                let mut col_ttl = Vec::with_capacity(tables.len());
                for t in tables {
                    col_name.push(Some(text_val(&t.name)));
                    col_ttl.push(Some(text_val(&t.ttl_display())));
                }
                build_query_resp(
                    statement_id,
                    is_table,
                    vec![
                        ("TableName", TSDataType::Text),
                        ("TTL(ms)", TSDataType::Text),
                    ],
                    vec![col_name, col_ttl],
                )
            } else {
                let mut col_name = Vec::with_capacity(tables.len());
                let mut col_ttl = Vec::with_capacity(tables.len());
                let mut col_status = Vec::with_capacity(tables.len());
                let mut col_comment = Vec::with_capacity(tables.len());
                let mut col_type = Vec::with_capacity(tables.len());
                let mut col_nlc = Vec::with_capacity(tables.len());
                for t in tables {
                    col_name.push(Some(text_val(&t.name)));
                    col_ttl.push(Some(text_val(&t.ttl_display())));
                    col_status.push(Some(text_val("USING")));
                    col_comment.push(t.comment.as_deref().map(text_val));
                    col_type.push(Some(text_val("BASE TABLE")));
                    let nlc = t
                        .properties
                        .get("need_last_cache")
                        .map(|v| !v.eq_ignore_ascii_case("false"))
                        .unwrap_or(true);
                    col_nlc.push(Some(TsValue::Boolean(nlc)));
                }
                build_query_resp(
                    statement_id,
                    is_table,
                    vec![
                        ("TableName", TSDataType::Text),
                        ("TTL(ms)", TSDataType::Text),
                        ("Status", TSDataType::Text),
                        ("Comment", TSDataType::Text),
                        ("TableType", TSDataType::Text),
                        ("NeedLastCache", TSDataType::Boolean),
                    ],
                    vec![
                        col_name,
                        col_ttl,
                        col_status,
                        col_comment,
                        col_type,
                        col_nlc,
                    ],
                )
            }
        }
        Statement::DescribeTable { target, details } => {
            let db = resolve_database(&target.database, session)?;
            let tbl_norm = normalize_ident(&target.name);
            if let Some(a) = auth {
                if !a.has_any_table_privilege_on_table(user, &db, &tbl_norm)? {
                    return Err(IoTDBError::status(
                        TSStatusCode::NoPermission,
                        format!("No permissions to describe table '{db}.{tbl_norm}'"),
                    ));
                }
            }
            let tbl = resolve_table(&target, session, catalog)?;
            let mut col_name = Vec::with_capacity(tbl.columns.len());
            let mut col_type = Vec::with_capacity(tbl.columns.len());
            let mut col_cat = Vec::with_capacity(tbl.columns.len());
            let mut col_status = Vec::with_capacity(tbl.columns.len());
            let mut col_comment = Vec::with_capacity(tbl.columns.len());
            for c in &tbl.columns {
                col_name.push(Some(text_val(&c.name)));
                col_type.push(Some(text_val(data_type_name(c.data_type))));
                col_cat.push(Some(text_val(c.category.as_str())));
                if details {
                    col_status.push(Some(text_val("USING")));
                    col_comment.push(c.comment.as_deref().map(text_val));
                }
            }
            if !details {
                build_query_resp(
                    statement_id,
                    is_table,
                    vec![
                        ("ColumnName", TSDataType::Text),
                        ("DataType", TSDataType::Text),
                        ("Category", TSDataType::Text),
                    ],
                    vec![col_name, col_type, col_cat],
                )
            } else {
                build_query_resp(
                    statement_id,
                    is_table,
                    vec![
                        ("ColumnName", TSDataType::Text),
                        ("DataType", TSDataType::Text),
                        ("Category", TSDataType::Text),
                        ("Status", TSDataType::Text),
                        ("Comment", TSDataType::Text),
                    ],
                    vec![col_name, col_type, col_cat, col_status, col_comment],
                )
            }
        }
        Statement::ShowCreateTable { target } => {
            let db = resolve_database(&target.database, session)?;
            let tbl_norm = normalize_ident(&target.name);
            if let Some(a) = auth {
                if !a.has_any_table_privilege_on_table(user, &db, &tbl_norm)? {
                    return Err(IoTDBError::status(
                        TSStatusCode::NoPermission,
                        format!("No permissions to inspect table '{db}.{tbl_norm}'"),
                    ));
                }
            }
            let tbl = resolve_table(&target, session, catalog)?;
            let cols_sql: Vec<String> = tbl
                .columns
                .iter()
                .map(|c| {
                    format!(
                        "\"{}\" {} {}",
                        c.name,
                        data_type_name(c.data_type),
                        c.category.as_str()
                    )
                })
                .collect();
            let create_sql = format!(
                "CREATE TABLE \"{}\" ({}) WITH (TTL='{}')",
                tbl.name,
                cols_sql.join(", "),
                tbl.ttl_display()
            );
            build_query_resp(
                statement_id,
                is_table,
                vec![
                    ("Table", TSDataType::Text),
                    ("Create Table", TSDataType::Text),
                ],
                vec![
                    vec![Some(text_val(&tbl.name))],
                    vec![Some(text_val(&create_sql))],
                ],
            )
        }
        Statement::ShowDevices {
            target,
            limit,
            offset,
            ..
        } => {
            let db = resolve_database(&target.database, session)?;
            let tbl_norm = normalize_ident(&target.name);
            if let Some(a) = auth {
                a.check_table_privilege(user, &db, Some(&tbl_norm), TablePrivilege::Select)?;
            }
            let tbl = resolve_table(&target, session, catalog)?;
            let devices = catalog.list_devices(&tbl.database, &tbl.name)?;
            let start = offset.unwrap_or(0).max(0) as usize;
            let sliced = if start >= devices.len() {
                &devices[0..0]
            } else {
                let rem = &devices[start..];
                match limit {
                    Some(l) if l >= 0 => &rem[..(l as usize).min(rem.len())],
                    _ => rem,
                }
            };

            let tag_cols = tbl.tag_columns();
            let attr_cols = tbl.attribute_columns();
            let mut headers: Vec<(String, TSDataType)> = Vec::new();
            let mut col_data: Vec<Vec<Option<TsValue>>> = Vec::new();
            for tc in &tag_cols {
                headers.push((tc.name.clone(), TSDataType::String));
                col_data.push(Vec::with_capacity(sliced.len()));
            }
            for ac in &attr_cols {
                headers.push((ac.name.clone(), TSDataType::String));
                col_data.push(Vec::with_capacity(sliced.len()));
            }
            for dev in sliced {
                for (i, _) in tag_cols.iter().enumerate() {
                    let v = dev.tag_values.get(i).and_then(|o| o.as_deref());
                    col_data[i].push(v.map(string_val));
                }
                for (j, ac) in attr_cols.iter().enumerate() {
                    let v = dev.attributes.get(&ac.name).and_then(|o| o.as_deref());
                    col_data[tag_cols.len() + j].push(v.map(string_val));
                }
            }
            let header_refs: Vec<(&str, TSDataType)> =
                headers.iter().map(|(n, dt)| (n.as_str(), *dt)).collect();
            build_query_resp(statement_id, is_table, header_refs, col_data)
        }
        Statement::CountDevices { target, .. } => {
            let db = resolve_database(&target.database, session)?;
            let tbl_norm = normalize_ident(&target.name);
            if let Some(a) = auth {
                a.check_table_privilege(user, &db, Some(&tbl_norm), TablePrivilege::Select)?;
            }
            let tbl = resolve_table(&target, session, catalog)?;
            let count = catalog.count_devices(&tbl.database, &tbl.name)?;
            build_query_resp(
                statement_id,
                is_table,
                vec![("count(devices)", TSDataType::Int64)],
                vec![vec![Some(TsValue::Int64(count))]],
            )
        }
        Statement::Insert(ins) => {
            if let Some(a) = auth {
                let (db, tbl) = resolve_object_name(&ins.table.to_string(), session)?;
                a.check_table_privilege(user, &db, Some(&tbl), TablePrivilege::Insert)?;
            }
            execute_insert_sql(&ins, session, catalog, storage)?;
            Ok(ok_ddl_resp(is_table))
        }
        Statement::Flush { .. } => {
            if let Some(a) = auth {
                check_any_system_priv(
                    a,
                    user,
                    &[SystemPrivilege::System, SystemPrivilege::Maintain],
                )?;
            }
            storage.flush_all()?;
            Ok(ok_ddl_resp(is_table))
        }
        Statement::Query(ref q) => {
            if let Some(a) = auth {
                check_query_select_privileges(a, user, q, session)?;
            }
            let trimmed = raw_sql
                .trim_start_matches('\u{feff}')
                .trim()
                .trim_end_matches(';')
                .trim();
            execute_select_query(
                trimmed,
                session,
                statement_id,
                catalog,
                storage,
                auth,
                is_table,
                forecast_backend,
                query_options,
            )
        }
        Statement::IoTDBAdmin { ref kind, .. } if kind == "SHOW_TIMEZONE" => build_query_resp(
            statement_id,
            is_table,
            vec![("CurrentTimeZone", TSDataType::String)],
            vec![vec![Some(string_val(&session.zone_id))]],
        ),
        Statement::IoTDBAdmin { ref kind, .. } if kind == "IOTDB_QUERY_EXT" => {
            let trimmed = raw_sql
                .trim_start_matches('\u{feff}')
                .trim()
                .trim_end_matches(';')
                .trim();
            if let Some(a) = auth {
                let expanded_for_auth =
                    expand_table_views_in_sql(trimmed, session.database.as_deref(), catalog)?;
                check_ext_query_select_privileges(a, user, &expanded_for_auth, session, catalog)?;
            }
            execute_select_query(
                trimmed,
                session,
                statement_id,
                catalog,
                storage,
                auth,
                is_table,
                forecast_backend,
                query_options,
            )
        }
        Statement::IoTDBAdmin { ref kind, ref raw } => {
            if let Some(resp) = try_execute_table_view_ddl(
                kind,
                raw,
                session,
                statement_id,
                catalog,
                auth,
                is_table,
            )? {
                return Ok(resp);
            }
            if let Some(resp) =
                try_execute_table_ops_sql(raw, session, catalog, storage, auth, is_table)?
            {
                return Ok(resp);
            }
            Err(IoTDBError::status(
                TSStatusCode::UnsupportedOperation,
                format!("statement execution not yet implemented: IoTDBAdmin({kind})"),
            ))
        }
        Statement::Delete(del) => {
            if let Some(a) = auth {
                let (db, tbl) = extract_delete_target(&del, session)?;
                a.check_table_privilege(user, &db, Some(&tbl), TablePrivilege::Delete)?;
            }
            execute_delete_sql(&del, session, catalog, storage)?;
            Ok(ok_ddl_resp(is_table))
        }
        Statement::Update(upd) => {
            if let Some(a) = auth {
                let (db, tbl) = extract_update_target(&upd, session)?;
                a.check_table_privilege(user, &db, Some(&tbl), TablePrivilege::Insert)?;
            }
            execute_update_sql(&upd, session, catalog)?;
            Ok(ok_ddl_resp(is_table))
        }
        Statement::Explain {
            analyze,
            ref statement,
        } => {
            if let Some(a) = auth {
                if let Statement::Query(q) = statement.as_ref() {
                    check_query_select_privileges(a, user, q, session)?;
                }
            }
            execute_explain_sql(
                raw_sql,
                analyze,
                session,
                statement_id,
                catalog,
                storage,
                auth,
                is_table,
                forecast_backend,
            )
        }
        Statement::ShowQueries => {
            if let Some(a) = auth {
                check_any_system_priv(
                    a,
                    user,
                    &[SystemPrivilege::System, SystemPrivilege::Maintain],
                )?;
            }
            build_query_resp(
                statement_id,
                is_table,
                vec![
                    ("query_id", TSDataType::String),
                    ("datanode_id", TSDataType::Int32),
                    ("start_time", TSDataType::Timestamp),
                    ("elapsed_time", TSDataType::Float),
                    ("statement", TSDataType::String),
                    ("user", TSDataType::String),
                ],
                vec![vec![], vec![], vec![], vec![], vec![], vec![]],
            )
        }
        Statement::ShowVariables => build_query_resp(
            statement_id,
            is_table,
            vec![("Variable", TSDataType::Text), ("Value", TSDataType::Text)],
            vec![
                vec![
                    Some(text_val("ClusterName")),
                    Some(text_val("defaultCluster")),
                    Some(text_val("TimestampPrecision")),
                    Some(text_val("TimePartitionInterval")),
                ],
                vec![
                    Some(text_val("defaultCluster")),
                    Some(text_val("standalone-rust")),
                    Some(text_val("ms")),
                    Some(text_val("604800000")),
                ],
            ],
        ),
        Statement::ShowCluster => {
            if let Some(a) = auth {
                check_any_system_priv(
                    a,
                    user,
                    &[SystemPrivilege::System, SystemPrivilege::Maintain],
                )?;
            }
            build_query_resp(
                statement_id,
                is_table,
                vec![
                    ("NodeID", TSDataType::Int32),
                    ("NodeType", TSDataType::Text),
                    ("Status", TSDataType::Text),
                    ("InternalAddress", TSDataType::Text),
                    ("InternalPort", TSDataType::Int32),
                    ("Version", TSDataType::Text),
                    ("BuildInfo", TSDataType::Text),
                ],
                vec![
                    vec![Some(TsValue::Int32(1))],
                    vec![Some(text_val("DataNode"))],
                    vec![Some(text_val("Running"))],
                    vec![Some(text_val("127.0.0.1"))],
                    vec![Some(TsValue::Int32(6667))],
                    vec![Some(text_val(IOTDB_VERSION))],
                    vec![Some(text_val(&format!("iotdb-rust-{IOTDB_VERSION}")))],
                ],
            )
        }
        other => Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            format!("statement execution not yet implemented: {other:?}"),
        )),
    }
}

fn resolve_database(explicit: &Option<String>, session: &ClientSession) -> Result<String> {
    if let Some(db) = explicit {
        return Ok(normalize_ident(db));
    }
    session
        .database
        .as_deref()
        .map(normalize_ident)
        .ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::SemanticError,
                "database is not specified; run USE <database> first or qualify the table name",
            )
        })
}

fn resolve_table(
    target: &QualifiedName,
    session: &ClientSession,
    catalog: &Catalog,
) -> Result<TableMeta> {
    let db = resolve_database(&target.database, session)?;
    catalog.get_table(&db, &target.name).ok_or_else(|| {
        IoTDBError::status(
            TSStatusCode::TableNotExists,
            format!(
                "Table '{db}.{}' does not exist",
                normalize_ident(&target.name)
            ),
        )
    })
}

fn ast_col_to_schema(def: ColumnDefinition) -> Result<ColumnSchema> {
    let category = match def.category {
        AstColumnCategory::Time => ColumnCategory::Time,
        AstColumnCategory::Tag => ColumnCategory::Tag,
        AstColumnCategory::Attribute => ColumnCategory::Attribute,
        AstColumnCategory::Field => ColumnCategory::Field,
    };
    let data_type = def.data_type.ok_or_else(|| {
        IoTDBError::status(
            TSStatusCode::SemanticError,
            format!("column '{}' missing data type", def.name),
        )
    })?;
    Ok(ColumnSchema {
        name: normalize_ident(&def.name),
        data_type,
        category,
        comment: def.comment,
    })
}

fn unwrap_create_properties(props: BTreeMap<String, Option<String>>) -> BTreeMap<String, String> {
    props
        .into_iter()
        .filter_map(|(k, v)| v.map(|val| (k, val)))
        .collect()
}

fn information_schema_tables() -> Vec<TableMeta> {
    [
        "databases",
        "tables",
        "columns",
        "queries",
        "pipes",
        "topics",
    ]
    .into_iter()
    .map(|name| TableMeta {
        database: INFORMATION_SCHEMA_DB.to_string(),
        name: name.to_string(),
        columns: Vec::new(),
        properties: BTreeMap::new(),
        comment: None,
    })
    .collect()
}

fn build_query_resp(
    query_id: i64,
    is_table: bool,
    headers: Vec<(&str, TSDataType)>,
    columns_data: Vec<Vec<Option<TsValue>>>,
) -> Result<TsExecuteStatementResp> {
    let row_count = columns_data.first().map(|c| c.len()).unwrap_or(0);
    let query_result = if row_count == 0 {
        Vec::new()
    } else {
        let timestamps = vec![0i64; row_count];
        let ts_cols: Vec<TsColumn> = headers
            .iter()
            .zip(columns_data)
            .map(|((_, dt), vals)| TsColumn::new(*dt, vals))
            .collect();
        let block = TsBlock::new(timestamps, ts_cols)?;
        vec![Bytes::from(block.serialize_to_bytes()?)]
    };

    let col_names: Vec<_> = headers
        .iter()
        .map(|(n, _)| (*n).to_string().into())
        .collect();
    let data_types: Vec<_> = headers
        .iter()
        .map(|(_, dt)| data_type_name(*dt).into())
        .collect();
    let idx_map: Vec<i32> = (0..headers.len() as i32).collect();

    Ok(TsExecuteStatementResp {
        status: ok_status(),
        query_id: Some(query_id),
        columns: Some(col_names),
        data_type_list: Some(data_types),
        ignore_time_stamp: Some(true),
        query_result: Some(query_result),
        more_data: Some(false),
        table_model: Some(is_table),
        column_index2_ts_block_column_index_list: Some(idx_map),
        ..Default::default()
    })
}

fn ok_ddl_resp(is_table: bool) -> TsExecuteStatementResp {
    TsExecuteStatementResp {
        status: ok_status(),
        table_model: Some(is_table),
        ..Default::default()
    }
}

fn ok_status() -> TsStatus {
    TsStatus {
        code: TSStatusCode::SuccessStatus.code(),
        ..Default::default()
    }
}

fn err_resp(code: TSStatusCode, msg: String) -> TsExecuteStatementResp {
    TsExecuteStatementResp {
        status: TsStatus {
            code: code.code(),
            message: Some(msg.into()),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn text_val(s: &str) -> TsValue {
    TsValue::Text(Binary::from(s))
}

fn string_val(s: &str) -> TsValue {
    TsValue::String(Binary::from(s))
}

fn data_type_name(dt: TSDataType) -> &'static str {
    match dt {
        TSDataType::Boolean => "BOOLEAN",
        TSDataType::Int32 => "INT32",
        TSDataType::Int64 => "INT64",
        TSDataType::Float => "FLOAT",
        TSDataType::Double => "DOUBLE",
        TSDataType::Text => "TEXT",
        TSDataType::Timestamp => "TIMESTAMP",
        TSDataType::Date => "DATE",
        TSDataType::Blob => "BLOB",
        TSDataType::String => "STRING",
        TSDataType::Vector => "VECTOR",
        TSDataType::Object => "OBJECT",
        TSDataType::Unknown => "UNKNOWN",
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_select_query(
    sql: &str,
    session: &ClientSession,
    statement_id: i64,
    catalog: &Catalog,
    storage: &StorageEngine,
    auth: Option<&Authorizer>,
    is_table: bool,
    forecast_backend: Option<Arc<dyn ForecastBackend>>,
    mut query_options: QueryExecOptions,
) -> Result<TsExecuteStatementResp> {
    let expanded_sql = expand_table_views_in_sql(sql, session.database.as_deref(), catalog)?;
    let max_rows = query_options.max_scan_rows.unwrap_or(DEFAULT_MAX_SCAN_ROWS);
    query_options.max_scan_rows = Some(max_rows);
    let providers =
        build_providers_for_sql(&expanded_sql, session, catalog, storage, auth, max_rows)?;
    let allow_read_tsfile = match auth {
        Some(a) => check_any_system_priv(
            a,
            &session.username,
            &[SystemPrivilege::System, SystemPrivilege::Maintain],
        )
        .is_ok(),
        None => true,
    };
    let mut tvf_config = TvfExecConfig::restricted(
        vec![storage.datanode_dir().to_path_buf()],
        allow_read_tsfile,
    );
    if let Some(fb) = forecast_backend {
        tvf_config = tvf_config.with_forecast_backend(fb);
    }
    let tvf_registry = TvfRegistry::with_builtins();

    let result_set = if let Ok(handle) = tokio::runtime::Handle::try_current() {
        tokio::task::block_in_place(|| {
            handle.block_on(execute_query_sql_with_options(
                &expanded_sql,
                providers,
                tvf_config,
                tvf_registry,
                query_options,
            ))
        })?
    } else {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;
        rt.block_on(execute_query_sql_with_options(
            &expanded_sql,
            providers,
            tvf_config,
            tvf_registry,
            query_options,
        ))?
    };

    let headers: Vec<(&str, TSDataType)> = result_set
        .columns
        .iter()
        .map(|c| (c.name.as_str(), c.data_type))
        .collect();
    let cols_data: Vec<Vec<Option<TsValue>>> = result_set
        .columns
        .iter()
        .map(|c| c.values.clone())
        .collect();

    build_query_resp(statement_id, is_table, headers, cols_data)
}

/// Extracts all normalized identifier tokens appearing in `sql` so `build_providers_for_sql`
/// only loads metadata and device lists for tables actually referenced by the query.
fn extract_sql_identifier_tokens(sql: &str) -> HashSet<String> {
    let mut tokens = HashSet::new();
    let bytes = sql.as_bytes();
    let n = bytes.len();
    let mut i = 0usize;
    while i < n {
        let b = bytes[i];
        if b == b'\'' {
            i += 1;
            while i < n {
                if bytes[i] == b'\'' {
                    i += 1;
                    if i < n && bytes[i] == b'\'' {
                        i += 1;
                    } else {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if b == b'"' || b == b'`' {
            let q = b;
            i += 1;
            let start = i;
            while i < n && bytes[i] != q {
                i += 1;
            }
            if i > start {
                tokens.insert(normalize_ident(&sql[start..i]));
            }
            if i < n {
                i += 1;
            }
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < n && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            tokens.insert(normalize_ident(&sql[start..i]));
            continue;
        }
        i += 1;
    }
    tokens
}

fn build_providers_for_sql(
    sql: &str,
    session: &ClientSession,
    catalog: &Catalog,
    storage: &StorageEngine,
    auth: Option<&Authorizer>,
    max_scan_rows: usize,
) -> Result<Vec<(String, Arc<IoTDBTableProvider>)>> {
    let referenced = extract_sql_identifier_tokens(sql);
    let mut providers: Vec<(String, Arc<IoTDBTableProvider>)> = Vec::new();
    let current_db = session.database.as_deref().map(normalize_ident);

    for db_meta in catalog.list_databases() {
        if db_meta.is_system {
            continue;
        }
        // Only inspect databases that are either the current session DB or explicitly referenced in SQL.
        let is_current_db = current_db.as_deref() == Some(db_meta.name.as_str());
        if !is_current_db && !referenced.is_empty() && !referenced.contains(&db_meta.name) {
            continue;
        }
        let tables = catalog.list_tables(&db_meta.name)?;
        if tables.is_empty() {
            continue;
        }
        let mut region_opt = None;
        for tbl in tables {
            if !referenced.is_empty() && !referenced.contains(&tbl.name) {
                continue;
            }
            if let Some(a) = auth {
                if a.check_table_privilege(
                    &session.username,
                    &db_meta.name,
                    Some(&tbl.name),
                    TablePrivilege::Select,
                )
                .is_err()
                {
                    continue;
                }
            }
            let region = match &region_opt {
                Some(r) => Arc::clone(r),
                None => {
                    let r = storage.get_or_open_region(&db_meta)?;
                    region_opt = Some(Arc::clone(&r));
                    r
                }
            };
            let cols: Vec<QueryColumnSpec> = tbl
                .columns
                .iter()
                .map(|c| QueryColumnSpec {
                    name: c.name.clone(),
                    data_type: c.data_type,
                    category: match c.category {
                        ColumnCategory::Time => QueryColumnCategory::Time,
                        ColumnCategory::Tag => QueryColumnCategory::Tag,
                        ColumnCategory::Attribute => QueryColumnCategory::Attribute,
                        ColumnCategory::Field => QueryColumnCategory::Field,
                    },
                })
                .collect();
            let raw_devices = catalog.list_devices(&db_meta.name, &tbl.name)?;
            let mut devs = Vec::with_capacity(raw_devices.len());
            for d in raw_devices {
                let mut segs = Vec::with_capacity(1 + d.tag_values.len());
                segs.push(Some(tbl.name.clone()));
                segs.extend(d.tag_values.clone());
                let device_id = DeviceID::StringArray(StringArrayDeviceID::from_segments(segs)?);
                devs.push(QueryDeviceSpec {
                    tag_values: d.tag_values,
                    attributes: d.attributes,
                    device_id,
                });
            }
            let provider = Arc::new(
                IoTDBTableProvider::new(&tbl.name, cols, devs, region)
                    .with_max_scan_rows(max_scan_rows),
            );
            if is_current_db {
                providers.push((tbl.name.clone(), Arc::clone(&provider)));
            }
            providers.push((format!("{}.{}", db_meta.name, tbl.name), provider));
        }
    }
    Ok(providers)
}

#[allow(clippy::too_many_arguments)]
fn execute_explain_sql(
    raw_sql: &str,
    analyze: bool,
    session: &ClientSession,
    statement_id: i64,
    catalog: &Catalog,
    storage: &StorageEngine,
    auth: Option<&Authorizer>,
    is_table: bool,
    forecast_backend: Option<Arc<dyn ForecastBackend>>,
) -> Result<TsExecuteStatementResp> {
    let trimmed = raw_sql
        .trim_start_matches('\u{feff}')
        .trim()
        .trim_end_matches(';')
        .trim();
    let after_explain = trimmed.get(7..).unwrap_or("").trim_start();
    let inner_sql = if analyze {
        let after_analyze = after_explain.get(7..).unwrap_or("").trim_start();
        if after_analyze
            .get(..7)
            .is_some_and(|w| w.eq_ignore_ascii_case("VERBOSE"))
            && after_analyze
                .as_bytes()
                .get(7)
                .is_none_or(|b| b.is_ascii_whitespace())
        {
            after_analyze[7..].trim_start()
        } else {
            after_analyze
        }
    } else {
        after_explain
    };
    let expanded_sql = expand_table_views_in_sql(inner_sql, session.database.as_deref(), catalog)?;
    let providers = build_providers_for_sql(
        &expanded_sql,
        session,
        catalog,
        storage,
        auth,
        DEFAULT_MAX_SCAN_ROWS,
    )?;
    let allow_read_tsfile = match auth {
        Some(a) => check_any_system_priv(
            a,
            &session.username,
            &[SystemPrivilege::System, SystemPrivilege::Maintain],
        )
        .is_ok(),
        None => true,
    };
    let mut tvf_config = TvfExecConfig::restricted(
        vec![storage.datanode_dir().to_path_buf()],
        allow_read_tsfile,
    );
    if let Some(fb) = forecast_backend {
        tvf_config = tvf_config.with_forecast_backend(fb);
    }
    let tvf_registry = TvfRegistry::with_builtins();
    let lines = if let Ok(handle) = tokio::runtime::Handle::try_current() {
        tokio::task::block_in_place(|| {
            handle.block_on(explain_query_sql_with_options(
                &expanded_sql,
                providers,
                analyze,
                tvf_config,
                tvf_registry,
            ))
        })?
    } else {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;
        rt.block_on(explain_query_sql_with_options(
            &expanded_sql,
            providers,
            analyze,
            tvf_config,
            tvf_registry,
        ))?
    };

    let col_name = if analyze {
        "Explain Analyze"
    } else {
        "distribution plan"
    };
    let vals: Vec<Option<TsValue>> = lines.into_iter().map(|l| Some(text_val(&l))).collect();
    build_query_resp(
        statement_id,
        is_table,
        vec![(col_name, TSDataType::Text)],
        vec![vals],
    )
}

fn execute_delete_sql(
    del: &Delete,
    session: &ClientSession,
    catalog: &Catalog,
    storage: &StorageEngine,
) -> Result<()> {
    let tables_from = match &del.from {
        FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t,
    };
    let Some(first) = tables_from.first() else {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "DELETE missing table name",
        ));
    };
    let TableFactor::Table { name, .. } = &first.relation else {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "DELETE target must be a table",
        ));
    };
    let (db_name, tbl_name) = resolve_object_name(&name.to_string(), session)?;
    let db_meta = catalog.get_database(&db_name).ok_or_else(|| {
        IoTDBError::status(
            TSStatusCode::DatabaseNotExist,
            format!("Database {db_name} doesn't exist"),
        )
    })?;
    let tbl_meta = catalog.get_table(&db_name, &tbl_name).ok_or_else(|| {
        IoTDBError::status(
            TSStatusCode::TableNotExists,
            format!("Table '{db_name}.{tbl_name}' does not exist"),
        )
    })?;

    let mut preds = DeletePredicates::default();
    if let Some(ref pred) = del.selection {
        extract_delete_predicates(pred, &tbl_meta, true, false, &mut preds)?;
    }

    // Empty time range (e.g. `time >= 200 AND time <= 100`) deletes 0 points.
    if preds.start_time > preds.end_time {
        return Ok(());
    }
    // Contradictory tag filter (e.g. `device = 'd1' AND device = 'd2'`) matches 0 devices.
    if preds.tag_filters.values().any(|vals| vals.is_empty()) {
        return Ok(());
    }

    // Build deletion path patterns for matching devices.
    let tag_cols = tbl_meta.tag_columns();
    let devices = catalog.list_devices(&db_name, &tbl_name)?;
    let mut paths = Vec::new();
    for dev in devices {
        let mut matched = true;
        for (tk, allowed) in &preds.tag_filters {
            if let Some(pos) = tag_cols.iter().position(|c| c.name == *tk) {
                let actual = dev.tag_values.get(pos).and_then(|o| o.as_deref());
                if !actual.is_some_and(|v| allowed.iter().any(|a| a == v)) {
                    matched = false;
                    break;
                }
            } else {
                matched = false;
                break;
            }
        }
        if matched {
            paths.push(format!("{}.*", dev.device_id));
        }
    }
    if paths.is_empty() && preds.tag_filters.is_empty() {
        paths.push(format!("{tbl_name}.**"));
    }

    if !paths.is_empty() {
        let node = DeleteDataNode {
            plan_node_id: "0".to_string(),
            search_index: 0,
            paths,
            start_time: preds.start_time,
            end_time: preds.end_time,
        };
        let region = storage.get_or_open_region(&db_meta)?;
        region.lock().write(&WritePlanNode::DeleteData(node))?;
    }
    Ok(())
}

fn execute_update_sql(
    stmt: &SpStatement,
    session: &ClientSession,
    catalog: &Catalog,
) -> Result<()> {
    let SpStatement::Update {
        table,
        assignments,
        selection,
        ..
    } = stmt
    else {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "expected UPDATE statement",
        ));
    };
    let TableFactor::Table { name, .. } = &table.relation else {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "UPDATE target must be a table",
        ));
    };
    let (db_name, tbl_name) = resolve_object_name(&name.to_string(), session)?;
    let tbl_meta = catalog.get_table(&db_name, &tbl_name).ok_or_else(|| {
        IoTDBError::status(
            TSStatusCode::TableNotExists,
            format!("Table '{db_name}.{tbl_name}' does not exist"),
        )
    })?;

    // Validate that all SET targets are ATTRIBUTE columns (IoTDB table-model rule).
    let mut updates: BTreeMap<String, Option<String>> = BTreeMap::new();
    for assign in assignments {
        let col = normalize_ident(assign.target.to_string().trim_matches('"'));
        let Some(col_meta) = tbl_meta.column(&col) else {
            return Err(IoTDBError::status(
                TSStatusCode::ColumnNotExists,
                format!("Column '{col}' does not exist in table '{db_name}.{tbl_name}'"),
            ));
        };
        if col_meta.category != ColumnCategory::Attribute {
            return Err(IoTDBError::status(
                TSStatusCode::SemanticError,
                format!(
                    "UPDATE only supports ATTRIBUTE columns, '{col}' is {}",
                    col_meta.category.as_str()
                ),
            ));
        }
        let val = expr_to_opt_string(&assign.value)?;
        updates.insert(col, val);
    }

    let mut preds = DeletePredicates::default();
    if let Some(ref pred) = selection {
        extract_delete_predicates(pred, &tbl_meta, false, true, &mut preds)?;
    }
    if preds.tag_filters.values().any(|vals| vals.is_empty()) {
        return Ok(());
    }

    let tag_cols = tbl_meta.tag_columns();
    let devices = catalog.list_devices(&db_name, &tbl_name)?;
    for dev in devices {
        let mut matched = true;
        for (tk, allowed) in &preds.tag_filters {
            let actual = if let Some(pos) = tag_cols.iter().position(|c| c.name == *tk) {
                dev.tag_values.get(pos).and_then(|o| o.as_deref())
            } else {
                dev.attributes.get(tk).and_then(|o| o.as_deref())
            };
            if !actual.is_some_and(|v| allowed.iter().any(|a| a == v)) {
                matched = false;
                break;
            }
        }
        if matched {
            catalog.upsert_device(&db_name, &tbl_name, dev.tag_values, updates.clone())?;
        }
    }
    Ok(())
}

fn resolve_object_name(raw: &str, session: &ClientSession) -> Result<(String, String)> {
    let parts: Vec<String> = raw
        .split('.')
        .map(|s| normalize_ident(s.trim_matches('"').trim_matches('`')))
        .collect();
    match parts.as_slice() {
        [tbl] => {
            let db = session.database.as_deref().ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::SemanticError,
                    "database is not specified; run USE <database> first or qualify the table name",
                )
            })?;
            Ok((normalize_ident(db), tbl.clone()))
        }
        [db, tbl] => Ok((db.clone(), tbl.clone())),
        _ => Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            format!("invalid table name '{raw}'"),
        )),
    }
}

struct DeletePredicates {
    start_time: i64,
    end_time: i64,
    /// Conjunctive allowed-value sets per TAG (or ATTRIBUTE for UPDATE) column.
    tag_filters: BTreeMap<String, Vec<String>>,
}

impl Default for DeletePredicates {
    fn default() -> Self {
        Self {
            start_time: i64::MIN,
            end_time: i64::MAX,
            tag_filters: BTreeMap::new(),
        }
    }
}

impl DeletePredicates {
    fn intersect_allowed(&mut self, col: String, allowed: Vec<String>) {
        match self.tag_filters.get_mut(&col) {
            Some(existing) => {
                existing.retain(|v| allowed.iter().any(|a| a == v));
            }
            None => {
                self.tag_filters.insert(col, allowed);
            }
        }
    }
}

/// Strictly parses `DELETE` / `UPDATE` `WHERE` predicates.
///
/// Any unsupported predicate (`OR`, `!=`, `LIKE`, `BETWEEN`, `IS NULL`, `NOT IN`, `FIELD`
/// column filters, `ATTRIBUTE` filters on `DELETE`, `time` filters on `UPDATE`, unknown columns,
/// or unparseable timestamp literals) MUST return an explicit error — NEVER silently ignore
/// predicates, which would otherwise wipe or overwrite the entire table.
fn extract_delete_predicates(
    expr: &SpExpr,
    tbl_meta: &TableMeta,
    allow_time: bool,
    allow_attr: bool,
    out: &mut DeletePredicates,
) -> Result<()> {
    match expr {
        SpExpr::Nested(inner) => {
            extract_delete_predicates(inner, tbl_meta, allow_time, allow_attr, out)
        }
        SpExpr::BinaryOp { left, op, right } => match op {
            BinaryOperator::And => {
                extract_delete_predicates(left, tbl_meta, allow_time, allow_attr, out)?;
                extract_delete_predicates(right, tbl_meta, allow_time, allow_attr, out)
            }
            BinaryOperator::Eq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq => {
                let (col, eff_op, lit) = if let Some(c) = sp_col_name(left) {
                    (c, op.clone(), right.as_ref())
                } else if let Some(c) = sp_col_name(right) {
                    let flipped = match op {
                        BinaryOperator::Gt => BinaryOperator::Lt,
                        BinaryOperator::GtEq => BinaryOperator::LtEq,
                        BinaryOperator::Lt => BinaryOperator::Gt,
                        BinaryOperator::LtEq => BinaryOperator::GtEq,
                        other => other.clone(),
                    };
                    (c, flipped, left.as_ref())
                } else {
                    return Err(IoTDBError::status(
                        TSStatusCode::UnsupportedOperation,
                        format!("unsupported WHERE expression in DELETE/UPDATE: {expr}"),
                    ));
                };

                let col_norm = normalize_ident(&col);
                if col_norm == "time" {
                    if !allow_time {
                        return Err(IoTDBError::status(
                            TSStatusCode::SemanticError,
                            "UPDATE WHERE clause does not support filtering on 'time'",
                        ));
                    }
                    let ts = sp_timestamp_ms(lit).ok_or_else(|| {
                        IoTDBError::status(
                            TSStatusCode::SemanticError,
                            format!("unsupported time literal in DELETE WHERE clause: {lit}"),
                        )
                    })?;
                    match eff_op {
                        BinaryOperator::Eq => {
                            out.start_time = out.start_time.max(ts);
                            out.end_time = out.end_time.min(ts);
                        }
                        BinaryOperator::GtEq => out.start_time = out.start_time.max(ts),
                        BinaryOperator::Gt => {
                            out.start_time = out.start_time.max(ts.saturating_add(1));
                        }
                        BinaryOperator::LtEq => out.end_time = out.end_time.min(ts),
                        BinaryOperator::Lt => {
                            out.end_time = out.end_time.min(ts.saturating_sub(1));
                        }
                        _ => unreachable!(),
                    }
                    return Ok(());
                }

                let Some(col_meta) = tbl_meta.column(&col_norm) else {
                    return Err(IoTDBError::status(
                        TSStatusCode::ColumnNotExists,
                        format!(
                            "Column '{col_norm}' does not exist in table '{}.{}'",
                            tbl_meta.database, tbl_meta.name
                        ),
                    ));
                };
                let allowed_cat = col_meta.category == ColumnCategory::Tag
                    || (allow_attr && col_meta.category == ColumnCategory::Attribute);
                if !allowed_cat {
                    return Err(IoTDBError::status(
                        TSStatusCode::UnsupportedOperation,
                        format!(
                            "WHERE clause does not support filtering on {} column '{}'",
                            col_meta.category.as_str(),
                            col_norm
                        ),
                    ));
                }
                if eff_op != BinaryOperator::Eq {
                    return Err(IoTDBError::status(
                        TSStatusCode::UnsupportedOperation,
                        format!(
                            "only '=' and 'IN (...)' predicates are supported on {} column '{}' in DELETE/UPDATE WHERE (got '{eff_op}')",
                            col_meta.category.as_str(),
                            col_norm
                        ),
                    ));
                }
                let s = sp_str(lit).ok_or_else(|| {
                    IoTDBError::status(
                        TSStatusCode::SemanticError,
                        format!("expected string literal for column '{col_norm}', got '{lit}'"),
                    )
                })?;
                out.intersect_allowed(col_norm, vec![s]);
                Ok(())
            }
            other => Err(IoTDBError::status(
                TSStatusCode::UnsupportedOperation,
                format!("unsupported operator '{other}' in DELETE/UPDATE WHERE clause: {expr}"),
            )),
        },
        SpExpr::InList {
            expr: target,
            list,
            negated,
        } => {
            if *negated {
                return Err(IoTDBError::status(
                    TSStatusCode::UnsupportedOperation,
                    format!("NOT IN is not supported in DELETE/UPDATE WHERE clause: {expr}"),
                ));
            }
            let Some(col) = sp_col_name(target) else {
                return Err(IoTDBError::status(
                    TSStatusCode::UnsupportedOperation,
                    format!("unsupported IN target in DELETE/UPDATE WHERE clause: {expr}"),
                ));
            };
            let col_norm = normalize_ident(&col);
            let Some(col_meta) = tbl_meta.column(&col_norm) else {
                return Err(IoTDBError::status(
                    TSStatusCode::ColumnNotExists,
                    format!(
                        "Column '{col_norm}' does not exist in table '{}.{}'",
                        tbl_meta.database, tbl_meta.name
                    ),
                ));
            };
            let allowed_cat = col_meta.category == ColumnCategory::Tag
                || (allow_attr && col_meta.category == ColumnCategory::Attribute);
            if !allowed_cat {
                return Err(IoTDBError::status(
                    TSStatusCode::UnsupportedOperation,
                    format!(
                        "IN predicate is not supported on {} column '{}' in DELETE/UPDATE WHERE",
                        col_meta.category.as_str(),
                        col_norm
                    ),
                ));
            }
            let mut allowed = Vec::with_capacity(list.len());
            for item in list {
                let s = sp_str(item).ok_or_else(|| {
                    IoTDBError::status(
                        TSStatusCode::SemanticError,
                        format!("IN list item for '{col_norm}' must be a string literal: {item}"),
                    )
                })?;
                allowed.push(s);
            }
            out.intersect_allowed(col_norm, allowed);
            Ok(())
        }
        other => Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            format!("unsupported predicate in DELETE/UPDATE WHERE clause: {other}"),
        )),
    }
}

fn sp_timestamp_ms(expr: &SpExpr) -> Option<i64> {
    if let Some(v) = sp_i64(expr) {
        return Some(v);
    }
    if let Some(s) = sp_str(expr) {
        return parse_iso8601_ms(&s);
    }
    None
}

/// Parses ISO-8601 timestamps (`YYYY-MM-DD`, `YYYY-MM-DD[T ]HH:MM:SS[.fff][Z|+HH:MM|-HH:MM]`)
/// into Unix epoch milliseconds.
fn parse_iso8601_ms(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if let Ok(v) = s.parse::<i64>() {
        return Some(v);
    }
    let (date_part, time_tz_part) = if let Some(idx) = s.find(['T', 't', ' ']) {
        (&s[..idx], Some(&s[idx + 1..]))
    } else {
        (s, None)
    };
    let mut dp = date_part.split('-');
    let year: i64 = dp.next()?.parse().ok()?;
    let month: u32 = dp.next()?.parse().ok()?;
    let day: u32 = dp.next()?.parse().ok()?;
    if dp.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }

    let (mut hour, mut min, mut sec, mut ms, mut tz_offset_secs) = (0i64, 0i64, 0i64, 0i64, 0i64);
    if let Some(mut t) = time_tz_part {
        if let Some(stripped) = t.strip_suffix('Z').or_else(|| t.strip_suffix('z')) {
            t = stripped;
        } else if let Some(pos) = t.rfind(['+', '-']) {
            if pos >= 8 {
                let sign = if t.as_bytes()[pos] == b'+' {
                    1i64
                } else {
                    -1i64
                };
                let tz = &t[pos + 1..];
                let (th, tm) = if let Some((h, m)) = tz.split_once(':') {
                    (h.parse::<i64>().ok()?, m.parse::<i64>().ok()?)
                } else if tz.len() == 4 {
                    (tz[..2].parse::<i64>().ok()?, tz[2..].parse::<i64>().ok()?)
                } else {
                    return None;
                };
                if !(0..=23).contains(&th) || !(0..=59).contains(&tm) {
                    return None;
                }
                tz_offset_secs = sign * (th * 3600 + tm * 60);
                t = &t[..pos];
            }
        }
        let (hms, frac_opt) = match t.split_once('.') {
            Some((a, b)) => (a, Some(b)),
            None => (t, None),
        };
        let mut tp = hms.split(':');
        hour = tp.next()?.parse().ok()?;
        min = tp.next()?.parse().ok()?;
        sec = tp.next().unwrap_or("0").parse().ok()?;
        if tp.next().is_some()
            || !(0..=23).contains(&hour)
            || !(0..=59).contains(&min)
            || !(0..=60).contains(&sec)
        {
            return None;
        }
        if let Some(frac) = frac_opt {
            if frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let padded = format!("{frac:0<3}");
            ms = padded[..3].parse().ok()?;
        }
    }

    // Howard Hinnant civil-from-days inverse: days since 1970-01-01.
    let y = year - if month <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = month as u64;
    let d = day as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + (doe as i64) - 719_468;
    let total_secs = days
        .checked_mul(86_400)?
        .checked_add(hour * 3600 + min * 60 + sec)?
        .checked_sub(tz_offset_secs)?;
    total_secs.checked_mul(1000)?.checked_add(ms)
}

fn sp_col_name(expr: &SpExpr) -> Option<String> {
    match expr {
        SpExpr::Identifier(id) => Some(id.value.clone()),
        _ => None,
    }
}

fn sp_i64(expr: &SpExpr) -> Option<i64> {
    match expr {
        SpExpr::Value(v) => match &v.value {
            SpValue::Number(s, _) => s.parse::<i64>().ok(),
            _ => None,
        },
        SpExpr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: inner,
        } => sp_i64(inner).map(|v| -v),
        _ => None,
    }
}

fn sp_str(expr: &SpExpr) -> Option<String> {
    match expr {
        SpExpr::Value(v) => match &v.value {
            SpValue::SingleQuotedString(s) | SpValue::DoubleQuotedString(s) => Some(s.clone()),
            _ => None,
        },
        _ => None,
    }
}

fn expr_to_opt_string(expr: &SpExpr) -> Result<Option<String>> {
    match expr {
        SpExpr::Value(v) => match &v.value {
            SpValue::Null => Ok(None),
            SpValue::SingleQuotedString(s) | SpValue::DoubleQuotedString(s) => Ok(Some(s.clone())),
            SpValue::Number(n, _) => Ok(Some(n.clone())),
            SpValue::Boolean(b) => Ok(Some(b.to_string())),
            other => Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("unsupported UPDATE value: {other:?}"),
            )),
        },
        other => Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            format!("unsupported UPDATE expression: {other}"),
        )),
    }
}

// ---------------------------------------------------------------------------
// Table-Model RBAC Enforcement & SQL Execution
// ---------------------------------------------------------------------------

fn check_any_system_priv(
    auth: &Authorizer,
    username: &str,
    candidates: &[SystemPrivilege],
) -> Result<()> {
    if username == SUPER_USER {
        return Ok(());
    }
    for &p in candidates {
        if auth.check_system_privilege(username, p).is_ok() {
            return Ok(());
        }
    }
    Err(IoTDBError::status(
        TSStatusCode::NoPermission,
        format!("User '{username}' lacks required system privilege {candidates:?}"),
    ))
}

fn check_db_privilege_or_manage(
    auth: &Authorizer,
    username: &str,
    database: &str,
    priv_type: TablePrivilege,
) -> Result<()> {
    if auth
        .check_table_privilege(username, database, None, priv_type)
        .is_ok()
    {
        return Ok(());
    }
    if auth
        .check_system_privilege(username, SystemPrivilege::ManageDatabase)
        .is_ok()
    {
        return Ok(());
    }
    Err(IoTDBError::status(
        TSStatusCode::NoPermission,
        format!("No permissions for {priv_type:?} on database '{database}'"),
    ))
}

fn extract_delete_target(del: &Delete, session: &ClientSession) -> Result<(String, String)> {
    let tables_from = match &del.from {
        FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t,
    };
    let Some(first) = tables_from.first() else {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "DELETE missing table name",
        ));
    };
    let TableFactor::Table { name, .. } = &first.relation else {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "DELETE target must be a table",
        ));
    };
    resolve_object_name(&name.to_string(), session)
}

fn extract_update_target(stmt: &SpStatement, session: &ClientSession) -> Result<(String, String)> {
    let SpStatement::Update { table, .. } = stmt else {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "expected UPDATE statement",
        ));
    };
    let TableFactor::Table { name, .. } = &table.relation else {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "UPDATE target must be a table",
        ));
    };
    resolve_object_name(&name.to_string(), session)
}

fn check_ext_query_select_privileges(
    auth: &Authorizer,
    username: &str,
    sql: &str,
    session: &ClientSession,
    catalog: &Catalog,
) -> Result<()> {
    // Strip single-quoted string literals so string values cannot masquerade as table names,
    // then verify `TablePrivilege::Select` against any catalog table referenced in the query.
    let mut stripped = String::with_capacity(sql.len());
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            stripped.push(' ');
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    i += 1;
                    if i < bytes.len() && bytes[i] == b'\'' {
                        i += 1;
                    } else {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
        } else {
            let ch = sql[i..].chars().next().unwrap();
            if ch.is_alphanumeric() || matches!(ch, '_' | '.' | '$' | '"' | '`') {
                stripped.push(ch);
            } else {
                stripped.push(' ');
            }
            i += ch.len_utf8();
        }
    }

    let cur_db = session.database.as_deref().map(normalize_ident);
    for raw_tok in stripped.split_whitespace() {
        let tok = raw_tok
            .trim_matches('.')
            .trim_matches('"')
            .trim_matches('`');
        if tok.is_empty() {
            continue;
        }
        if let Some((d, t)) = tok.split_once('.') {
            let db = normalize_ident(d.trim_matches('"').trim_matches('`'));
            let tbl = normalize_ident(t.trim_matches('"').trim_matches('`'));
            if db != INFORMATION_SCHEMA_DB && catalog.get_table(&db, &tbl).is_some() {
                auth.check_table_privilege(username, &db, Some(&tbl), TablePrivilege::Select)?;
            }
        } else if let Some(ref db) = cur_db {
            let tbl = normalize_ident(tok);
            if db != INFORMATION_SCHEMA_DB && catalog.get_table(db, &tbl).is_some() {
                auth.check_table_privilege(username, db, Some(&tbl), TablePrivilege::Select)?;
            }
        }
    }
    Ok(())
}

fn check_query_select_privileges(
    auth: &Authorizer,
    username: &str,
    query: &SpQuery,
    session: &ClientSession,
) -> Result<()> {
    let mut cte_names = std::collections::BTreeSet::new();
    let mut table_refs = Vec::new();
    collect_query_table_refs(query, &mut cte_names, &mut table_refs);
    for raw_name in table_refs {
        let stripped = raw_name.trim();
        let simple_norm = normalize_ident(stripped.trim_matches('"').trim_matches('`'));
        if !stripped.contains('.') && cte_names.contains(&simple_norm) {
            continue;
        }
        if let Ok((db, tbl)) = resolve_object_name(stripped, session) {
            if db == INFORMATION_SCHEMA_DB {
                continue;
            }
            auth.check_table_privilege(username, &db, Some(&tbl), TablePrivilege::Select)?;
        }
    }
    Ok(())
}

fn collect_query_table_refs(
    query: &SpQuery,
    cte_names: &mut std::collections::BTreeSet<String>,
    out: &mut Vec<String>,
) {
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            cte_names.insert(normalize_ident(&cte.alias.name.value));
            collect_query_table_refs(&cte.query, cte_names, out);
        }
    }
    collect_set_expr_table_refs(&query.body, cte_names, out);
}

fn collect_set_expr_table_refs(
    expr: &SetExpr,
    cte_names: &mut std::collections::BTreeSet<String>,
    out: &mut Vec<String>,
) {
    match expr {
        SetExpr::Select(sel) => {
            for twj in &sel.from {
                collect_factor_table_refs(&twj.relation, cte_names, out);
                for j in &twj.joins {
                    collect_factor_table_refs(&j.relation, cte_names, out);
                }
            }
            if let Some(pred) = &sel.selection {
                collect_expr_subquery_refs(pred, cte_names, out);
            }
        }
        SetExpr::Query(sub) => collect_query_table_refs(sub, cte_names, out),
        SetExpr::SetOperation { left, right, .. } => {
            collect_set_expr_table_refs(left, cte_names, out);
            collect_set_expr_table_refs(right, cte_names, out);
        }
        _ => {}
    }
}

fn collect_factor_table_refs(
    factor: &TableFactor,
    cte_names: &mut std::collections::BTreeSet<String>,
    out: &mut Vec<String>,
) {
    match factor {
        TableFactor::Table { name, args, .. } => {
            if let Some(tf_args) = args {
                for (idx, farg) in tf_args.args.iter().enumerate() {
                    let (param_name, arg_expr) = match farg {
                        sqlparser::ast::FunctionArg::Named { name, arg, .. } => {
                            (Some(name.value.to_ascii_uppercase()), arg)
                        }
                        sqlparser::ast::FunctionArg::ExprNamed { arg, .. } => (None, arg),
                        sqlparser::ast::FunctionArg::Unnamed(arg) => (None, arg),
                    };
                    let is_table_param = match param_name.as_deref() {
                        Some("DATA" | "INPUT" | "TABLE" | "TARGETS") => true,
                        None => idx == 0,
                        _ => false,
                    };
                    if let sqlparser::ast::FunctionArgExpr::Expr(e) = arg_expr {
                        match e {
                            SpExpr::Identifier(ident) if is_table_param => {
                                out.push(ident.value.clone());
                            }
                            SpExpr::CompoundIdentifier(idents)
                                if is_table_param && idents.len() == 2 =>
                            {
                                out.push(format!("{}.{}", idents[0].value, idents[1].value));
                            }
                            other => collect_expr_subquery_refs(other, cte_names, out),
                        }
                    }
                }
            } else {
                out.push(name.to_string());
            }
        }
        TableFactor::Derived { subquery, .. } => {
            collect_query_table_refs(subquery, cte_names, out);
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            collect_factor_table_refs(&table_with_joins.relation, cte_names, out);
            for j in &table_with_joins.joins {
                collect_factor_table_refs(&j.relation, cte_names, out);
            }
        }
        _ => {}
    }
}

fn collect_expr_subquery_refs(
    expr: &SpExpr,
    cte_names: &mut std::collections::BTreeSet<String>,
    out: &mut Vec<String>,
) {
    match expr {
        SpExpr::Subquery(q) | SpExpr::Exists { subquery: q, .. } => {
            collect_query_table_refs(q, cte_names, out);
        }
        SpExpr::InSubquery { expr, subquery, .. } => {
            collect_expr_subquery_refs(expr, cte_names, out);
            collect_query_table_refs(subquery, cte_names, out);
        }
        SpExpr::BinaryOp { left, right, .. } => {
            collect_expr_subquery_refs(left, cte_names, out);
            collect_expr_subquery_refs(right, cte_names, out);
        }
        SpExpr::UnaryOp { expr, .. } | SpExpr::Nested(expr) => {
            collect_expr_subquery_refs(expr, cte_names, out);
        }
        _ => {}
    }
}

fn parse_table_privilege_name(name: &str) -> Result<TablePrivilege> {
    match name.to_ascii_uppercase().as_str() {
        "CREATE" => Ok(TablePrivilege::Create),
        "DROP" => Ok(TablePrivilege::Drop),
        "ALTER" => Ok(TablePrivilege::Alter),
        "SELECT" => Ok(TablePrivilege::Select),
        "INSERT" => Ok(TablePrivilege::Insert),
        "DELETE" => Ok(TablePrivilege::Delete),
        other => Err(IoTDBError::status(
            TSStatusCode::IllegalPrivilege,
            format!("unknown table privilege '{other}'"),
        )),
    }
}

fn parse_system_privilege_name(name: &str) -> Result<SystemPrivilege> {
    match name.to_ascii_uppercase().as_str() {
        "MANAGE_USER" => Ok(SystemPrivilege::ManageUser),
        "MANAGE_ROLE" => Ok(SystemPrivilege::ManageRole),
        "MANAGE_DATABASE" => Ok(SystemPrivilege::ManageDatabase),
        "MAINTAIN" => Ok(SystemPrivilege::Maintain),
        "USE_UDF" => Ok(SystemPrivilege::UseUdf),
        "USE_TRIGGER" => Ok(SystemPrivilege::UseTrigger),
        "USE_PIPE" => Ok(SystemPrivilege::UsePipe),
        "USE_CQ" => Ok(SystemPrivilege::UseCq),
        "EXTEND_TEMPLATE" => Ok(SystemPrivilege::ExtendTemplate),
        "SECURITY" => Ok(SystemPrivilege::Security),
        "AUDIT" => Ok(SystemPrivilege::Audit),
        "SYSTEM" => Ok(SystemPrivilege::System),
        other => Err(IoTDBError::status(
            TSStatusCode::IllegalPrivilege,
            format!("unknown system privilege '{other}'"),
        )),
    }
}

fn resolve_table_scope(
    ast_scope: AstTablePrivilegeScope,
    session: &ClientSession,
) -> Result<TableScope> {
    match ast_scope {
        AstTablePrivilegeScope::Any => Ok(TableScope::Any),
        AstTablePrivilegeScope::Database(db) => Ok(TableScope::Database(normalize_ident(&db))),
        AstTablePrivilegeScope::Table(qname) => {
            let db = resolve_database(&qname.database, session)?;
            Ok(TableScope::Table {
                database: db,
                table: normalize_ident(&qname.name),
            })
        }
    }
}

fn execute_table_auth_stmt(
    stmt: TableAuthStatement,
    session: &ClientSession,
    statement_id: i64,
    auth: &Authorizer,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    let caller = session.username.as_str();
    match stmt {
        TableAuthStatement::CreateUser { username, password } => {
            check_any_system_priv(
                auth,
                caller,
                &[SystemPrivilege::Security, SystemPrivilege::ManageUser],
            )?;
            auth.create_user(&username, &password)?;
            Ok(ok_ddl_resp(is_table))
        }
        TableAuthStatement::DropUser { username } => {
            check_any_system_priv(
                auth,
                caller,
                &[SystemPrivilege::Security, SystemPrivilege::ManageUser],
            )?;
            auth.drop_user(&username)?;
            Ok(ok_ddl_resp(is_table))
        }
        TableAuthStatement::AlterUserPassword { username, password } => {
            let preserve_sid = if caller == username {
                Some(session.session_id)
            } else {
                check_any_system_priv(
                    auth,
                    caller,
                    &[SystemPrivilege::Security, SystemPrivilege::ManageUser],
                )?;
                None
            };
            auth.alter_user_password_preserving_session(&username, &password, preserve_sid)?;
            Ok(ok_ddl_resp(is_table))
        }
        TableAuthStatement::CreateRole { role_name } => {
            check_any_system_priv(
                auth,
                caller,
                &[SystemPrivilege::Security, SystemPrivilege::ManageRole],
            )?;
            auth.create_role(&role_name)?;
            Ok(ok_ddl_resp(is_table))
        }
        TableAuthStatement::DropRole { role_name } => {
            check_any_system_priv(
                auth,
                caller,
                &[SystemPrivilege::Security, SystemPrivilege::ManageRole],
            )?;
            auth.drop_role(&role_name)?;
            Ok(ok_ddl_resp(is_table))
        }
        TableAuthStatement::GrantRole {
            role_name,
            username,
        } => {
            check_any_system_priv(
                auth,
                caller,
                &[
                    SystemPrivilege::Security,
                    SystemPrivilege::ManageRole,
                    SystemPrivilege::ManageUser,
                ],
            )?;
            auth.grant_role_to_user(&role_name, &username)?;
            Ok(ok_ddl_resp(is_table))
        }
        TableAuthStatement::RevokeRole {
            role_name,
            username,
        } => {
            check_any_system_priv(
                auth,
                caller,
                &[
                    SystemPrivilege::Security,
                    SystemPrivilege::ManageRole,
                    SystemPrivilege::ManageUser,
                ],
            )?;
            auth.revoke_role_from_user(&role_name, &username)?;
            Ok(ok_ddl_resp(is_table))
        }
        TableAuthStatement::Grant {
            privileges,
            holder_type,
            holder_name,
            ..
        } => {
            check_any_system_priv(
                auth,
                caller,
                &[
                    SystemPrivilege::Security,
                    SystemPrivilege::ManageUser,
                    SystemPrivilege::ManageRole,
                ],
            )?;
            apply_privilege_mutation(auth, session, privileges, holder_type, &holder_name, true)?;
            Ok(ok_ddl_resp(is_table))
        }
        TableAuthStatement::Revoke {
            privileges,
            holder_type,
            holder_name,
            ..
        } => {
            check_any_system_priv(
                auth,
                caller,
                &[
                    SystemPrivilege::Security,
                    SystemPrivilege::ManageUser,
                    SystemPrivilege::ManageRole,
                ],
            )?;
            apply_privilege_mutation(auth, session, privileges, holder_type, &holder_name, false)?;
            Ok(ok_ddl_resp(is_table))
        }
        TableAuthStatement::ListUsers { of_role } => {
            check_any_system_priv(
                auth,
                caller,
                &[SystemPrivilege::Security, SystemPrivilege::ManageUser],
            )?;
            let users = match of_role {
                Some(r) => auth.list_users_of_role(&r)?,
                None => auth.list_users(),
            };
            let col = users.into_iter().map(|u| Some(text_val(&u))).collect();
            build_query_resp(
                statement_id,
                is_table,
                vec![("User", TSDataType::Text)],
                vec![col],
            )
        }
        TableAuthStatement::ListRoles { of_user } => {
            if of_user.as_deref() != Some(caller) {
                check_any_system_priv(
                    auth,
                    caller,
                    &[SystemPrivilege::Security, SystemPrivilege::ManageRole],
                )?;
            }
            let roles = match of_user {
                Some(u) => auth.list_user_roles(&u)?,
                None => auth.list_roles(),
            };
            let col = roles.into_iter().map(|r| Some(text_val(&r))).collect();
            build_query_resp(
                statement_id,
                is_table,
                vec![("Role", TSDataType::Text)],
                vec![col],
            )
        }
        TableAuthStatement::ListUserPrivileges { username } => {
            if caller != username {
                check_any_system_priv(
                    auth,
                    caller,
                    &[SystemPrivilege::Security, SystemPrivilege::ManageUser],
                )?;
            }
            let direct = auth.list_user_privileges(&username)?;
            let roles = auth.list_user_roles(&username)?;
            let mut rows = Vec::new();
            append_privilege_rows("", &direct, &mut rows);
            for role_name in roles {
                if let Ok(rprivs) = auth.list_role_privileges(&role_name) {
                    append_privilege_rows(&role_name, &rprivs, &mut rows);
                }
            }
            build_privileges_resp(statement_id, is_table, rows)
        }
        TableAuthStatement::ListRolePrivileges { role_name } => {
            let caller_has_role = auth
                .list_user_roles(caller)
                .map(|rs| rs.contains(&role_name))
                .unwrap_or(false);
            if !caller_has_role {
                check_any_system_priv(
                    auth,
                    caller,
                    &[SystemPrivilege::Security, SystemPrivilege::ManageRole],
                )?;
            }
            let rprivs = auth.list_role_privileges(&role_name)?;
            let mut rows = Vec::new();
            append_privilege_rows(&role_name, &rprivs, &mut rows);
            build_privileges_resp(statement_id, is_table, rows)
        }
    }
}

fn apply_privilege_mutation(
    auth: &Authorizer,
    session: &ClientSession,
    privileges: AstTablePrivilegeKind,
    holder_type: AuthHolderType,
    holder_name: &str,
    is_grant: bool,
) -> Result<()> {
    match privileges {
        AstTablePrivilegeKind::AllGlobal => {
            let all_sys = [
                SystemPrivilege::ManageUser,
                SystemPrivilege::ManageRole,
                SystemPrivilege::ManageDatabase,
                SystemPrivilege::Maintain,
                SystemPrivilege::Security,
                SystemPrivilege::Audit,
                SystemPrivilege::System,
            ];
            for sp in all_sys {
                match (holder_type, is_grant) {
                    (AuthHolderType::User, true) => {
                        auth.grant_user_system_privilege(holder_name, sp)?;
                    }
                    (AuthHolderType::User, false) => {
                        auth.revoke_user_system_privilege(holder_name, sp)?;
                    }
                    (AuthHolderType::Role, true) => {
                        auth.grant_role_system_privilege(holder_name, sp)?;
                    }
                    (AuthHolderType::Role, false) => {
                        auth.revoke_role_system_privilege(holder_name, sp)?;
                    }
                }
            }
            for tp in TablePrivilege::ALL {
                match (holder_type, is_grant) {
                    (AuthHolderType::User, true) => {
                        auth.grant_user_table_privilege(holder_name, TableScope::Any, tp)?;
                    }
                    (AuthHolderType::User, false) => {
                        auth.revoke_user_table_privilege(holder_name, &TableScope::Any, tp)?;
                    }
                    (AuthHolderType::Role, true) => {
                        auth.grant_role_table_privilege(holder_name, TableScope::Any, tp)?;
                    }
                    (AuthHolderType::Role, false) => {
                        auth.revoke_role_table_privilege(holder_name, &TableScope::Any, tp)?;
                    }
                }
            }
        }
        AstTablePrivilegeKind::System(names) => {
            for name in names {
                let sp = parse_system_privilege_name(&name)?;
                match (holder_type, is_grant) {
                    (AuthHolderType::User, true) => {
                        auth.grant_user_system_privilege(holder_name, sp)?;
                    }
                    (AuthHolderType::User, false) => {
                        auth.revoke_user_system_privilege(holder_name, sp)?;
                    }
                    (AuthHolderType::Role, true) => {
                        auth.grant_role_system_privilege(holder_name, sp)?;
                    }
                    (AuthHolderType::Role, false) => {
                        auth.revoke_role_system_privilege(holder_name, sp)?;
                    }
                }
            }
        }
        AstTablePrivilegeKind::Object { privileges, scope } => {
            let resolved_scope = resolve_table_scope(scope, session)?;
            let mut priv_list = Vec::new();
            for p in privileges {
                if p.eq_ignore_ascii_case("ALL") {
                    priv_list.extend(TablePrivilege::ALL);
                } else {
                    priv_list.push(parse_table_privilege_name(&p)?);
                }
            }
            for tp in priv_list {
                match (holder_type, is_grant) {
                    (AuthHolderType::User, true) => {
                        auth.grant_user_table_privilege(holder_name, resolved_scope.clone(), tp)?;
                    }
                    (AuthHolderType::User, false) => {
                        auth.revoke_user_table_privilege(holder_name, &resolved_scope, tp)?;
                    }
                    (AuthHolderType::Role, true) => {
                        auth.grant_role_table_privilege(holder_name, resolved_scope.clone(), tp)?;
                    }
                    (AuthHolderType::Role, false) => {
                        auth.revoke_role_table_privilege(holder_name, &resolved_scope, tp)?;
                    }
                }
            }
        }
    }
    Ok(())
}

fn append_privilege_rows(
    role_label: &str,
    privs: &PrivilegeSet,
    out: &mut Vec<(String, String, String, bool)>,
) {
    for sp in &privs.system {
        out.push((
            role_label.to_string(),
            String::new(),
            sp.as_str().to_string(),
            false,
        ));
    }
    for (scope, tprivs) in privs.table_scopes.values() {
        let scope_str = scope.display_label();
        for tp in tprivs {
            out.push((
                role_label.to_string(),
                scope_str.clone(),
                tp.as_str().to_string(),
                false,
            ));
        }
    }
}

fn build_privileges_resp(
    statement_id: i64,
    is_table: bool,
    rows: Vec<(String, String, String, bool)>,
) -> Result<TsExecuteStatementResp> {
    let mut col_role = Vec::with_capacity(rows.len());
    let mut col_scope = Vec::with_capacity(rows.len());
    let mut col_priv = Vec::with_capacity(rows.len());
    let mut col_grant = Vec::with_capacity(rows.len());
    for (r, s, p, g) in rows {
        col_role.push(Some(text_val(&r)));
        col_scope.push(Some(text_val(&s)));
        col_priv.push(Some(text_val(&p)));
        col_grant.push(Some(TsValue::Boolean(g)));
    }
    build_query_resp(
        statement_id,
        is_table,
        vec![
            ("Role", TSDataType::Text),
            ("Scope", TSDataType::Text),
            ("Privileges", TSDataType::Text),
            ("GrantOption", TSDataType::Boolean),
        ],
        vec![col_role, col_scope, col_priv, col_grant],
    )
}
