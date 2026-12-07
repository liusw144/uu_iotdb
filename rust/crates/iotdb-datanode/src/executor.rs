// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/execution/config/metadata/relational/*.java
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/schema/column/ColumnHeaderConstant.java

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use iotdb_common::{IoTDBError, Result, TSStatusCode, IOTDB_VERSION};
use iotdb_plan_serde::{DeleteDataNode, WritePlanNode};
use iotdb_query::{
    execute_query_sql, explain_query_sql, IoTDBTableProvider, QueryColumnCategory, QueryColumnSpec,
    QueryDeviceSpec,
};
use iotdb_sql::{AlterTableAction, AstColumnCategory, ColumnDefinition, QualifiedName, Statement};
use iotdb_thrift::client::TsExecuteStatementResp;
use iotdb_thrift::common::TsStatus;
use sqlparser::ast::{
    BinaryOperator, Delete, Expr as SpExpr, FromTable, Statement as SpStatement, TableFactor,
    UnaryOperator, Value as SpValue,
};
use tsfile::device_id::{DeviceID, StringArrayDeviceID};
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

use crate::catalog::{
    normalize_ident, Catalog, ColumnCategory, ColumnSchema, TableMeta, INFORMATION_SCHEMA_DB,
};
use crate::session::{ClientSession, SessionManager, SqlDialect};
use crate::storage_engine::StorageEngine;
use crate::tsblock::{TsBlock, TsColumn};
use crate::write::execute_insert_sql;

/// Execute a single SQL statement in the standalone Rust DataNode.
pub fn execute_statement(
    sql: &str,
    session_id: i64,
    statement_id: i64,
    sessions: &SessionManager,
    catalog: &Catalog,
    storage: &StorageEngine,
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

    match exec_ast(
        sql,
        stmt,
        &session,
        statement_id,
        sessions,
        catalog,
        storage,
        is_table,
    ) {
        Ok(resp) => resp,
        Err(e) => err_resp(e.status_code(), e.to_string()),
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
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    match stmt {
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
            let props = unwrap_create_properties(properties);
            catalog.create_database(&name, if_not_exists, props)?;
            Ok(ok_ddl_resp(is_table))
        }
        Statement::AlterDB {
            name,
            if_exists,
            properties,
        } => {
            catalog.alter_database_set_properties(&name, if_exists, properties)?;
            Ok(ok_ddl_resp(is_table))
        }
        Statement::DropDB { name, if_exists } => {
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
            sessions.set_database(session.session_id, Some(norm.clone()))?;
            let mut resp = ok_ddl_resp(is_table);
            resp.database = Some(norm.into());
            Ok(resp)
        }
        Statement::ShowDB { details } => {
            let dbs = catalog.list_databases();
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
            let count = catalog.list_databases().len() as i64;
            build_query_resp(
                statement_id,
                is_table,
                vec![("count(database)", TSDataType::Int64)],
                vec![vec![Some(TsValue::Int64(count))]],
            )
        }
        Statement::ShowCreateDB { name } => {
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
            catalog.drop_table(&db, &target.name, if_exists)?;
            Ok(ok_ddl_resp(is_table))
        }
        Statement::AlterTable {
            target,
            if_exists,
            action,
        } => {
            let db = resolve_database(&target.database, session)?;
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
            let tables = if db == INFORMATION_SCHEMA_DB {
                information_schema_tables()
            } else {
                catalog.list_tables(&db)?
            };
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
            execute_insert_sql(&ins, session, catalog, storage)?;
            Ok(ok_ddl_resp(is_table))
        }
        Statement::Flush { .. } => {
            storage.flush_all()?;
            Ok(ok_ddl_resp(is_table))
        }
        Statement::Query(_) => {
            let trimmed = raw_sql
                .trim_start_matches('\u{feff}')
                .trim()
                .trim_end_matches(';')
                .trim();
            execute_select_query(trimmed, session, statement_id, catalog, storage, is_table)
        }
        Statement::IoTDBAdmin { ref kind, .. } if kind == "IOTDB_QUERY_EXT" => {
            let trimmed = raw_sql
                .trim_start_matches('\u{feff}')
                .trim()
                .trim_end_matches(';')
                .trim();
            execute_select_query(trimmed, session, statement_id, catalog, storage, is_table)
        }
        Statement::Delete(del) => {
            execute_delete_sql(&del, session, catalog, storage)?;
            Ok(ok_ddl_resp(is_table))
        }
        Statement::Update(upd) => {
            execute_update_sql(&upd, session, catalog)?;
            Ok(ok_ddl_resp(is_table))
        }
        Statement::Explain { analyze, .. } => execute_explain_sql(
            raw_sql,
            analyze,
            session,
            statement_id,
            catalog,
            storage,
            is_table,
        ),
        Statement::ShowQueries => build_query_resp(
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
        ),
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
        Statement::ShowCluster => build_query_resp(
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
        ),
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

fn execute_select_query(
    sql: &str,
    session: &ClientSession,
    statement_id: i64,
    catalog: &Catalog,
    storage: &StorageEngine,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    let mut providers: Vec<(String, Arc<IoTDBTableProvider>)> = Vec::new();
    let current_db = session.database.as_deref().map(normalize_ident);

    for db_meta in catalog.list_databases() {
        if db_meta.is_system {
            continue;
        }
        let tables = catalog.list_tables(&db_meta.name)?;
        if tables.is_empty() {
            continue;
        }
        let region = storage.get_or_open_region(&db_meta)?;
        for tbl in tables {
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
            let provider = Arc::new(IoTDBTableProvider::new(
                &tbl.name,
                cols,
                devs,
                Arc::clone(&region),
            ));
            if current_db.as_deref() == Some(db_meta.name.as_str()) {
                providers.push((tbl.name.clone(), Arc::clone(&provider)));
            }
            providers.push((format!("{}.{}", db_meta.name, tbl.name), provider));
        }
    }

    let result_set = if let Ok(handle) = tokio::runtime::Handle::try_current() {
        tokio::task::block_in_place(|| handle.block_on(execute_query_sql(sql, providers)))?
    } else {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;
        rt.block_on(execute_query_sql(sql, providers))?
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

fn build_all_providers(
    session: &ClientSession,
    catalog: &Catalog,
    storage: &StorageEngine,
) -> Result<Vec<(String, Arc<IoTDBTableProvider>)>> {
    let mut providers: Vec<(String, Arc<IoTDBTableProvider>)> = Vec::new();
    let current_db = session.database.as_deref().map(normalize_ident);

    for db_meta in catalog.list_databases() {
        if db_meta.is_system {
            continue;
        }
        let tables = catalog.list_tables(&db_meta.name)?;
        if tables.is_empty() {
            continue;
        }
        let region = storage.get_or_open_region(&db_meta)?;
        for tbl in tables {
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
            let provider = Arc::new(IoTDBTableProvider::new(
                &tbl.name,
                cols,
                devs,
                Arc::clone(&region),
            ));
            if current_db.as_deref() == Some(db_meta.name.as_str()) {
                providers.push((tbl.name.clone(), Arc::clone(&provider)));
            }
            providers.push((format!("{}.{}", db_meta.name, tbl.name), provider));
        }
    }
    Ok(providers)
}

fn execute_explain_sql(
    raw_sql: &str,
    analyze: bool,
    session: &ClientSession,
    statement_id: i64,
    catalog: &Catalog,
    storage: &StorageEngine,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    let trimmed = raw_sql
        .trim_start_matches('\u{feff}')
        .trim()
        .trim_end_matches(';')
        .trim();
    let after_explain = trimmed.get(7..).unwrap_or("").trim_start();
    let inner_sql = if analyze {
        after_explain
            .get(7..)
            .unwrap_or("")
            .trim_start()
            .trim_start_matches("VERBOSE")
            .trim_start()
    } else {
        after_explain
    };
    let providers = build_all_providers(session, catalog, storage)?;
    let lines = if let Ok(handle) = tokio::runtime::Handle::try_current() {
        tokio::task::block_in_place(|| handle.block_on(explain_query_sql(inner_sql, providers)))?
    } else {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;
        rt.block_on(explain_query_sql(inner_sql, providers))?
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

    let mut start_time = i64::MIN;
    let mut end_time = i64::MAX;
    let mut tag_eqs: BTreeMap<String, String> = BTreeMap::new();
    if let Some(ref pred) = del.selection {
        extract_delete_predicates(pred, &mut start_time, &mut end_time, &mut tag_eqs);
    }

    // Build deletion path patterns for matching devices.
    let tag_cols = tbl_meta.tag_columns();
    let devices = catalog.list_devices(&db_name, &tbl_name)?;
    let mut paths = Vec::new();
    for dev in devices {
        let mut matched = true;
        for (tk, tv) in &tag_eqs {
            if let Some(pos) = tag_cols.iter().position(|c| c.name == *tk) {
                if dev.tag_values.get(pos).and_then(|o| o.as_deref()) != Some(tv.as_str()) {
                    matched = false;
                    break;
                }
            }
        }
        if matched {
            paths.push(format!("{}.*", dev.device_id));
        }
    }
    if paths.is_empty() && tag_eqs.is_empty() {
        paths.push(format!("{tbl_name}.**"));
    }

    if !paths.is_empty() {
        let node = DeleteDataNode {
            plan_node_id: "0".to_string(),
            search_index: 0,
            paths,
            start_time,
            end_time,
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

    let mut tag_eqs: BTreeMap<String, String> = BTreeMap::new();
    let mut dummy_s = i64::MIN;
    let mut dummy_e = i64::MAX;
    if let Some(ref pred) = selection {
        extract_delete_predicates(pred, &mut dummy_s, &mut dummy_e, &mut tag_eqs);
    }

    let tag_cols = tbl_meta.tag_columns();
    let devices = catalog.list_devices(&db_name, &tbl_name)?;
    for dev in devices {
        let mut matched = true;
        for (tk, tv) in &tag_eqs {
            if let Some(pos) = tag_cols.iter().position(|c| c.name == *tk) {
                if dev.tag_values.get(pos).and_then(|o| o.as_deref()) != Some(tv.as_str()) {
                    matched = false;
                    break;
                }
            } else if dev.attributes.get(tk).and_then(|o| o.as_deref()) != Some(tv.as_str()) {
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

fn extract_delete_predicates(
    expr: &SpExpr,
    start_time: &mut i64,
    end_time: &mut i64,
    eq_map: &mut BTreeMap<String, String>,
) {
    match expr {
        SpExpr::BinaryOp { left, op, right } => match op {
            BinaryOperator::And => {
                extract_delete_predicates(left, start_time, end_time, eq_map);
                extract_delete_predicates(right, start_time, end_time, eq_map);
            }
            BinaryOperator::Eq => {
                if let (Some(col), Some(v)) = (sp_col_name(left), sp_i64(right)) {
                    if col.eq_ignore_ascii_case("time") {
                        *start_time = (*start_time).max(v);
                        *end_time = (*end_time).min(v);
                    }
                } else if let (Some(col), Some(s)) = (sp_col_name(left), sp_str(right)) {
                    eq_map.insert(normalize_ident(&col), s);
                }
            }
            BinaryOperator::GtEq => {
                if let (Some(col), Some(v)) = (sp_col_name(left), sp_i64(right)) {
                    if col.eq_ignore_ascii_case("time") {
                        *start_time = (*start_time).max(v);
                    }
                }
            }
            BinaryOperator::Gt => {
                if let (Some(col), Some(v)) = (sp_col_name(left), sp_i64(right)) {
                    if col.eq_ignore_ascii_case("time") {
                        *start_time = (*start_time).max(v.saturating_add(1));
                    }
                }
            }
            BinaryOperator::LtEq => {
                if let (Some(col), Some(v)) = (sp_col_name(left), sp_i64(right)) {
                    if col.eq_ignore_ascii_case("time") {
                        *end_time = (*end_time).min(v);
                    }
                }
            }
            BinaryOperator::Lt => {
                if let (Some(col), Some(v)) = (sp_col_name(left), sp_i64(right)) {
                    if col.eq_ignore_ascii_case("time") {
                        *end_time = (*end_time).min(v.saturating_sub(1));
                    }
                }
            }
            _ => {}
        },
        SpExpr::Nested(inner) => extract_delete_predicates(inner, start_time, end_time, eq_map),
        _ => {}
    }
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
