// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/Coordinator.java
//! Unified tree-model SQL statement executor with RBAC enforcement and `TsBlock` wire responses.

use std::sync::Arc;

use bytes::Bytes;
use iotdb_common::{PartialPath, Result, TSStatusCode, IOTDB_VERSION};
use iotdb_query::{execute_tree_advanced_query_sql, QueryResultSet, TreeDataSource, TreeLastCache};
use iotdb_schema::SchemaRegion;
use iotdb_sql::{parse_tree_sql, TreeStatement};
use iotdb_storage::DataRegion;
use iotdb_thrift::client::TsExecuteStatementResp;
use iotdb_thrift::common::TsStatus;
use parking_lot::Mutex;
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

use crate::auth::{Authorizer, SystemPrivilege, TreePrivilege};
use crate::ops_sql::try_execute_tree_ops_sql;
use crate::region_migrate::parse_cluster_ops_sql;
use crate::session::ClientSession;
use crate::storage_engine::StorageEngine;
use crate::template_view::try_execute_tree_template_or_view_sql;
use crate::tree_write::{execute_tree_ddl_or_insert_sql, TreeWriteConfig};
use crate::tsblock::{TsBlock, TsColumn};

struct StorageTreeDataSource<'a>(&'a StorageEngine);

impl TreeDataSource for StorageTreeDataSource<'_> {
    fn get_region(&self, database: &str) -> Result<Option<Arc<Mutex<DataRegion>>>> {
        Ok(Some(self.0.get_or_open_tree_region(database)?))
    }
}

/// Verifies Tree-model RBAC privileges for a non-query DDL/DML SQL statement before execution
/// on REST (`/rest/v1|v2/nonQuery`) or clustered Tree coordinators.
pub fn check_tree_ddl_or_dml_rbac(auth: &Authorizer, user: &str, sql: &str) -> Result<()> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let Ok(stmt) = parse_tree_sql(trimmed) else {
        return Ok(());
    };
    match stmt {
        TreeStatement::CreateDatabase { path, .. }
        | TreeStatement::CreateTimeseries { path, .. }
        | TreeStatement::AlterTimeseries { path, .. } => {
            let pat = PartialPath::parse(&path)?;
            auth.check_tree_privilege(user, &pat, TreePrivilege::WriteSchema)
        }
        TreeStatement::CreateAlignedTimeseries { device_path, .. } => {
            let pat = PartialPath::parse(&device_path)?;
            auth.check_tree_privilege(user, &pat, TreePrivilege::WriteSchema)
        }
        TreeStatement::DeleteDatabase { patterns }
        | TreeStatement::DeleteTimeseries { patterns } => {
            for p in patterns {
                let pat = PartialPath::parse(&p)?;
                auth.check_tree_privilege(user, &pat, TreePrivilege::WriteSchema)?;
            }
            Ok(())
        }
        TreeStatement::Insert { device_path, .. } => {
            let pat = PartialPath::parse(&device_path)?;
            auth.check_tree_privilege(user, &pat, TreePrivilege::WriteData)
        }
        TreeStatement::DeleteData { paths, .. } => {
            for p in paths {
                let pat = PartialPath::parse(&p)?;
                auth.check_tree_privilege(user, &pat, TreePrivilege::WriteData)?;
            }
            Ok(())
        }
        TreeStatement::SetTtl { path, .. } | TreeStatement::UnsetTtl { path } => {
            let pat = PartialPath::parse(&path)?;
            auth.check_tree_privilege(user, &pat, TreePrivilege::WriteSchema)
        }
        TreeStatement::Flush { .. } => auth.check_system_privilege(user, SystemPrivilege::Maintain),
        _ => Ok(()),
    }
}

/// Executes a tree-model SQL statement with RBAC privilege checks and encodes
/// query/show results into `TsExecuteStatementResp` (`TsBlock` wire frames).
#[allow(clippy::too_many_arguments)]
pub fn execute_tree_statement(
    sql: &str,
    session: &ClientSession,
    auth: &Authorizer,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    write_cfg: &TreeWriteConfig,
    last_cache: &TreeLastCache,
) -> TsExecuteStatementResp {
    match execute_tree_statement_inner(sql, session, auth, schema, storage, write_cfg, last_cache) {
        Ok(resp) => resp,
        Err(e) => err_resp(e.status_code(), e.to_string()),
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_tree_statement_inner(
    sql: &str,
    session: &ClientSession,
    auth: &Authorizer,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    write_cfg: &TreeWriteConfig,
    last_cache: &TreeLastCache,
) -> Result<TsExecuteStatementResp> {
    let user = &session.username;

    // Upstream #19522: `SHOW CREATE DATABASE <db>` and `SHOW CREATE TIMESERIES <path>`.
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if trimmed.eq_ignore_ascii_case("SHOW TIMEZONE") {
        let cols = vec![(
            "CurrentTimeZone",
            TSDataType::Text,
            vec![Some(TsValue::Text(Binary::from_str_utf8(&session.zone_id)))],
        )];
        return build_dataset_resp(cols, true);
    }
    if let Some(resp) = try_execute_show_create(trimmed, user, auth, schema)? {
        return Ok(resp);
    }
    if let Some(resp) = try_execute_cluster_show(trimmed, user, auth, schema, storage)? {
        return Ok(resp);
    }
    if let Some(resp) = try_execute_tree_template_or_view_sql(trimmed, user, auth, schema)? {
        return Ok(resp);
    }
    if let Some(resp) = try_execute_tree_ops_sql(trimmed, user, auth, schema, storage, write_cfg)? {
        return Ok(resp);
    }
    if parse_cluster_ops_sql(trimmed).is_some() {
        auth.check_system_privilege(user, SystemPrivilege::Maintain)?;
        return Err(iotdb_common::IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            "MIGRATE/EXTEND/REMOVE REGION and REMOVE DATANODE require cluster mode (--seed-config-node)",
        ));
    }

    // Upstream #19581: Support trailing `TZ('<zone>')` time zone clause on SELECT queries.
    let effective_sql = strip_tz_clause(trimmed)?;
    let stmt = parse_tree_sql(&effective_sql)?;

    match &stmt {
        TreeStatement::ShowVersion => {
            let cols = vec![
                (
                    "Version",
                    TSDataType::Text,
                    vec![Some(TsValue::Text(Binary::from_str_utf8(IOTDB_VERSION)))],
                ),
                (
                    "BuildInfo",
                    TSDataType::Text,
                    vec![Some(TsValue::Text(Binary::from_str_utf8("uu-iotdb-rust")))],
                ),
            ];
            build_dataset_resp(cols, true)
        }
        TreeStatement::ShowDatabases { pattern, .. } => {
            let pat = PartialPath::parse(pattern.as_deref().unwrap_or("root.**"))?;
            auth.check_tree_privilege(user, &pat, TreePrivilege::ReadSchema)?;
            let dbs = schema.list_databases(&pat);
            let vals = dbs
                .into_iter()
                .map(|d| Some(TsValue::Text(Binary::from_str_utf8(&d))))
                .collect();
            build_dataset_resp(vec![("Database", TSDataType::Text, vals)], true)
        }
        TreeStatement::ShowTimeseries { pattern, .. } => {
            let pat = PartialPath::parse(pattern.as_deref().unwrap_or("root.**"))?;
            auth.check_tree_privilege(user, &pat, TreePrivilege::ReadSchema)?;
            let list = schema.show_timeseries(&pat, false, None)?;
            let paths = list
                .iter()
                .map(|s| Some(TsValue::Text(Binary::from_str_utf8(&s.full_path))))
                .collect();
            let dbs = list
                .iter()
                .map(|s| Some(TsValue::Text(Binary::from_str_utf8(&s.database))))
                .collect();
            let dts = list
                .iter()
                .map(|s| {
                    Some(TsValue::Text(Binary::from_str_utf8(
                        s.data_type.as_java_name(),
                    )))
                })
                .collect();
            build_dataset_resp(
                vec![
                    ("Timeseries", TSDataType::Text, paths),
                    ("Database", TSDataType::Text, dbs),
                    ("DataType", TSDataType::Text, dts),
                ],
                true,
            )
        }
        TreeStatement::ShowDevices { pattern, .. } => {
            let pat = PartialPath::parse(pattern.as_deref().unwrap_or("root.**"))?;
            auth.check_tree_privilege(user, &pat, TreePrivilege::ReadSchema)?;
            let list = schema.show_devices(&pat, false)?;
            let devs = list
                .iter()
                .map(|d| Some(TsValue::Text(Binary::from_str_utf8(&d.device_path))))
                .collect();
            let aligned = list
                .iter()
                .map(|d| Some(TsValue::Boolean(d.is_aligned)))
                .collect();
            build_dataset_resp(
                vec![
                    ("Device", TSDataType::Text, devs),
                    ("IsAligned", TSDataType::Boolean, aligned),
                ],
                true,
            )
        }
        TreeStatement::CountDatabases { pattern } => {
            let pat = PartialPath::parse(pattern.as_deref().unwrap_or("root.**"))?;
            auth.check_tree_privilege(user, &pat, TreePrivilege::ReadSchema)?;
            let n = schema.list_databases(&pat).len() as i64;
            build_dataset_resp(
                vec![("count", TSDataType::Int64, vec![Some(TsValue::Int64(n))])],
                true,
            )
        }
        TreeStatement::CountTimeseries { pattern, .. } => {
            let pat = PartialPath::parse(pattern.as_deref().unwrap_or("root.**"))?;
            auth.check_tree_privilege(user, &pat, TreePrivilege::ReadSchema)?;
            let n = schema.count_timeseries(&pat, false, None)? as i64;
            build_dataset_resp(
                vec![(
                    "count(timeseries)",
                    TSDataType::Int64,
                    vec![Some(TsValue::Int64(n))],
                )],
                true,
            )
        }
        TreeStatement::CountDevices { pattern } => {
            let pat = PartialPath::parse(pattern.as_deref().unwrap_or("root.**"))?;
            auth.check_tree_privilege(user, &pat, TreePrivilege::ReadSchema)?;
            let n = schema.count_devices(&pat, false)? as i64;
            build_dataset_resp(
                vec![(
                    "count(devices)",
                    TSDataType::Int64,
                    vec![Some(TsValue::Int64(n))],
                )],
                true,
            )
        }
        TreeStatement::Select(sel) => {
            for from_p in &sel.from_paths {
                let pat = PartialPath::parse(from_p)?;
                auth.check_tree_privilege(user, &pat, TreePrivilege::ReadData)?;
            }
            let ds = StorageTreeDataSource(storage);
            let rs =
                execute_tree_advanced_query_sql(&effective_sql, schema, &ds, Some(last_cache))?;
            result_set_to_resp(rs)
        }
        TreeStatement::CreateDatabase { path, .. }
        | TreeStatement::CreateTimeseries { path, .. }
        | TreeStatement::AlterTimeseries { path, .. } => {
            let pat = PartialPath::parse(path)?;
            auth.check_tree_privilege(user, &pat, TreePrivilege::WriteSchema)?;
            execute_tree_ddl_or_insert_sql(sql, schema, storage, write_cfg)?;
            Ok(ok_empty_resp())
        }
        TreeStatement::CreateAlignedTimeseries { device_path, .. } => {
            let pat = PartialPath::parse(device_path)?;
            auth.check_tree_privilege(user, &pat, TreePrivilege::WriteSchema)?;
            execute_tree_ddl_or_insert_sql(sql, schema, storage, write_cfg)?;
            Ok(ok_empty_resp())
        }
        TreeStatement::DeleteDatabase { ref patterns }
        | TreeStatement::DeleteTimeseries { ref patterns } => {
            for p in patterns {
                let pat = PartialPath::parse(p)?;
                auth.check_tree_privilege(user, &pat, TreePrivilege::WriteSchema)?;
            }
            execute_tree_ddl_or_insert_sql(sql, schema, storage, write_cfg)?;
            for p in patterns {
                let prefix = p.trim_end_matches(".*").trim_end_matches(".**");
                last_cache.invalidate_prefix(prefix);
            }
            Ok(ok_empty_resp())
        }
        TreeStatement::Insert {
            ref device_path, ..
        } => {
            let pat = PartialPath::parse(device_path)?;
            auth.check_tree_privilege(user, &pat, TreePrivilege::WriteData)?;
            execute_tree_ddl_or_insert_sql(sql, schema, storage, write_cfg)?;
            last_cache.invalidate_prefix(device_path);
            let _ = storage.maybe_auto_flush();
            Ok(ok_empty_resp())
        }
        TreeStatement::Flush { .. } => {
            auth.check_system_privilege(user, SystemPrivilege::Maintain)?;
            storage.flush_all()?;
            schema.snapshot()?;
            Ok(ok_empty_resp())
        }
        TreeStatement::AdminCommand { verb, rest } => {
            execute_rbac_admin_sql(verb, rest, user, auth, storage)
        }
        _ => {
            execute_tree_ddl_or_insert_sql(sql, schema, storage, write_cfg)?;
            Ok(ok_empty_resp())
        }
    }
}

/// Executes RBAC and system administrative SQL commands (`CREATE/DROP USER`,
/// `CREATE/DROP ROLE`, `GRANT <priv> ON <path> TO USER <u>`, `LIST USER`, `LIST ROLE`,
/// `SET SYSTEM TO READONLY`, `SET SYSTEM TO RUNNING`).
fn execute_rbac_admin_sql(
    verb: &str,
    rest: &str,
    caller: &str,
    auth: &Authorizer,
    storage: &StorageEngine,
) -> Result<TsExecuteStatementResp> {
    let tokens: Vec<String> = rest
        .split_whitespace()
        .map(|t| t.trim_matches('\'').trim_matches('"').to_string())
        .collect();
    let v = verb.to_ascii_uppercase();

    if v == "SET"
        && tokens.len() >= 3
        && tokens[0].eq_ignore_ascii_case("SYSTEM")
        && tokens[1].eq_ignore_ascii_case("TO")
    {
        auth.check_system_privilege(caller, SystemPrivilege::Maintain)?;
        if tokens[2].eq_ignore_ascii_case("READONLY") {
            storage.set_read_only(true);
            return Ok(ok_empty_resp());
        }
        if tokens[2].eq_ignore_ascii_case("RUNNING") {
            storage.set_read_only(false);
            return Ok(ok_empty_resp());
        }
    }

    if v == "CREATE"
        && tokens
            .first()
            .is_some_and(|t| t.eq_ignore_ascii_case("USER"))
        && tokens.len() >= 3
    {
        auth.check_system_privilege(caller, SystemPrivilege::ManageUser)?;
        auth.create_user(&tokens[1], &tokens[2])?;
        return Ok(ok_empty_resp());
    }
    if v == "DROP"
        && tokens
            .first()
            .is_some_and(|t| t.eq_ignore_ascii_case("USER"))
        && tokens.len() >= 2
    {
        auth.check_system_privilege(caller, SystemPrivilege::ManageUser)?;
        auth.drop_user(&tokens[1])?;
        return Ok(ok_empty_resp());
    }
    if v == "CREATE"
        && tokens
            .first()
            .is_some_and(|t| t.eq_ignore_ascii_case("ROLE"))
        && tokens.len() >= 2
    {
        auth.check_system_privilege(caller, SystemPrivilege::ManageRole)?;
        auth.create_role(&tokens[1])?;
        return Ok(ok_empty_resp());
    }
    if v == "DROP"
        && tokens
            .first()
            .is_some_and(|t| t.eq_ignore_ascii_case("ROLE"))
        && tokens.len() >= 2
    {
        auth.check_system_privilege(caller, SystemPrivilege::ManageRole)?;
        auth.drop_role(&tokens[1])?;
        return Ok(ok_empty_resp());
    }
    if v == "LIST"
        && tokens
            .first()
            .is_some_and(|t| t.eq_ignore_ascii_case("USER"))
    {
        auth.check_system_privilege(caller, SystemPrivilege::ManageUser)?;
        let vals = auth
            .list_users()
            .into_iter()
            .map(|u| Some(TsValue::Text(Binary::from_str_utf8(&u))))
            .collect();
        return build_dataset_resp(vec![("User", TSDataType::Text, vals)], true);
    }
    if v == "LIST"
        && tokens
            .first()
            .is_some_and(|t| t.eq_ignore_ascii_case("ROLE"))
    {
        auth.check_system_privilege(caller, SystemPrivilege::ManageRole)?;
        let vals = auth
            .list_roles()
            .into_iter()
            .map(|r| Some(TsValue::Text(Binary::from_str_utf8(&r))))
            .collect();
        return build_dataset_resp(vec![("Role", TSDataType::Text, vals)], true);
    }
    if v == "GRANT" && tokens.len() >= 4 {
        auth.check_system_privilege(caller, SystemPrivilege::ManageUser)?;
        // Support `GRANT READ_DATA ON root.sg.** TO USER alice`
        if let Some(on_pos) = tokens.iter().position(|t| t.eq_ignore_ascii_case("ON")) {
            let priv_str = tokens[0].to_ascii_uppercase();
            let tree_priv = match priv_str.as_str() {
                "READ_DATA" => TreePrivilege::ReadData,
                "WRITE_DATA" => TreePrivilege::WriteData,
                "READ_SCHEMA" => TreePrivilege::ReadSchema,
                "WRITE_SCHEMA" => TreePrivilege::WriteSchema,
                _ => {
                    return Err(iotdb_common::IoTDBError::status(
                        TSStatusCode::UnknownAuthPrivilege,
                        format!("unknown privilege '{priv_str}'"),
                    ))
                }
            };
            // Reconstruct path between ON and TO (compacting spaces around dots).
            let to_pos = tokens
                .iter()
                .position(|t| t.eq_ignore_ascii_case("TO"))
                .unwrap_or(tokens.len());
            let path = tokens[on_pos + 1..to_pos].join("");
            let target_user = tokens.last().cloned().unwrap_or_default();
            auth.grant_user_tree_privilege(&target_user, &path, tree_priv)?;
            return Ok(ok_empty_resp());
        }
    }

    Err(iotdb_common::IoTDBError::status(
        TSStatusCode::UnsupportedOperation,
        format!("unsupported admin command: {verb} {rest}"),
    ))
}

fn result_set_to_resp(rs: QueryResultSet) -> Result<TsExecuteStatementResp> {
    let has_time = !rs.columns.is_empty() && rs.columns[0].name == "Time";
    let start_col = usize::from(has_time);
    let times: Vec<i64> = if has_time {
        rs.columns[0]
            .values
            .iter()
            .map(|v| match v {
                Some(TsValue::Timestamp(t)) | Some(TsValue::Int64(t)) => *t,
                _ => 0,
            })
            .collect()
    } else {
        vec![0; rs.row_count]
    };

    let col_names: Vec<iotdb_thrift::pilota::FastStr> = rs.columns[start_col..]
        .iter()
        .map(|c| c.name.clone().into())
        .collect();
    let data_types: Vec<iotdb_thrift::pilota::FastStr> = rs.columns[start_col..]
        .iter()
        .map(|c| c.data_type.as_java_name().into())
        .collect();

    let query_result = if rs.row_count == 0 {
        Some(vec![])
    } else {
        let ts_cols: Vec<TsColumn> = rs.columns[start_col..]
            .iter()
            .map(|c| TsColumn {
                data_type: c.data_type,
                values: c.values.clone(),
            })
            .collect();
        let blk = TsBlock::new(times, ts_cols)?;
        Some(vec![Bytes::from(blk.serialize_to_bytes()?)])
    };

    Ok(TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        query_id: Some(1),
        columns: Some(col_names),
        data_type_list: Some(data_types),
        ignore_time_stamp: Some(!has_time),
        query_result,
        more_data: Some(false),
        ..Default::default()
    })
}

fn build_dataset_resp(
    cols: Vec<(&str, TSDataType, Vec<Option<TsValue>>)>,
    ignore_timestamp: bool,
) -> Result<TsExecuteStatementResp> {
    let row_count = cols.first().map(|c| c.2.len()).unwrap_or(0);
    let col_names: Vec<iotdb_thrift::pilota::FastStr> = cols
        .iter()
        .map(|(n, _, _)| (*n).to_string().into())
        .collect();
    let data_types: Vec<iotdb_thrift::pilota::FastStr> = cols
        .iter()
        .map(|(_, dt, _)| dt.as_java_name().into())
        .collect();

    let query_result = if row_count == 0 {
        Some(vec![])
    } else {
        let ts_cols: Vec<TsColumn> = cols
            .into_iter()
            .map(|(_, dt, values)| TsColumn {
                data_type: dt,
                values,
            })
            .collect();
        let blk = TsBlock::new(vec![0; row_count], ts_cols)?;
        Some(vec![Bytes::from(blk.serialize_to_bytes()?)])
    };

    Ok(TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        query_id: Some(1),
        columns: Some(col_names),
        data_type_list: Some(data_types),
        ignore_time_stamp: Some(ignore_timestamp),
        query_result,
        more_data: Some(false),
        ..Default::default()
    })
}

fn ok_empty_resp() -> TsExecuteStatementResp {
    TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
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

/// Handles `SHOW CLUSTER`, `SHOW DATANODES`, and `SHOW REGIONS` cluster inspection statements.
fn try_execute_cluster_show(
    trimmed: &str,
    user: &str,
    auth: &Authorizer,
    schema: &SchemaRegion,
    storage: &StorageEngine,
) -> Result<Option<TsExecuteStatementResp>> {
    let upper = trimmed.to_ascii_uppercase();
    let tokens: Vec<&str> = upper.split_whitespace().collect();
    if tokens.as_slice() == ["SHOW", "CLUSTER"] || tokens.as_slice() == ["SHOW", "DATANODES"] {
        auth.check_system_privilege(user, SystemPrivilege::Audit)?;
        let status_str = if storage.is_read_only() {
            "ReadOnly"
        } else {
            "Running"
        };
        let cols = vec![
            ("NodeID", TSDataType::Int32, vec![Some(TsValue::Int32(1))]),
            (
                "NodeType",
                TSDataType::Text,
                vec![Some(TsValue::Text(Binary::from_str_utf8("DataNode")))],
            ),
            (
                "Status",
                TSDataType::Text,
                vec![Some(TsValue::Text(Binary::from_str_utf8(status_str)))],
            ),
            (
                "InternalAddress",
                TSDataType::Text,
                vec![Some(TsValue::Text(Binary::from_str_utf8("127.0.0.1")))],
            ),
            (
                "InternalPort",
                TSDataType::Int32,
                vec![Some(TsValue::Int32(6667))],
            ),
            (
                "Version",
                TSDataType::Text,
                vec![Some(TsValue::Text(Binary::from_str_utf8(IOTDB_VERSION)))],
            ),
        ];
        return Ok(Some(build_dataset_resp(cols, true)?));
    }
    if tokens.as_slice() == ["SHOW", "REGIONS"] {
        auth.check_system_privilege(user, SystemPrivilege::Audit)?;
        let pat = PartialPath::parse("root.**")?;
        let dbs = schema.list_databases(&pat);
        let status_str = if storage.is_read_only() {
            "ReadOnly"
        } else {
            "Running"
        };
        let mut rids = Vec::with_capacity(dbs.len());
        let mut types = Vec::with_capacity(dbs.len());
        let mut statuses = Vec::with_capacity(dbs.len());
        let mut db_vals = Vec::with_capacity(dbs.len());
        let mut dn_ids = Vec::with_capacity(dbs.len());
        for (idx, db) in dbs.into_iter().enumerate() {
            rids.push(Some(TsValue::Int32((idx + 1) as i32)));
            types.push(Some(TsValue::Text(Binary::from_str_utf8("DataRegion"))));
            statuses.push(Some(TsValue::Text(Binary::from_str_utf8(status_str))));
            db_vals.push(Some(TsValue::Text(Binary::from_str_utf8(&db))));
            dn_ids.push(Some(TsValue::Int32(1)));
        }
        let cols = vec![
            ("RegionId", TSDataType::Int32, rids),
            ("Type", TSDataType::Text, types),
            ("Status", TSDataType::Text, statuses),
            ("Database", TSDataType::Text, db_vals),
            ("DataNodeId", TSDataType::Int32, dn_ids),
        ];
        return Ok(Some(build_dataset_resp(cols, true)?));
    }
    Ok(None)
}

/// Upstream `#19522`: Executes `SHOW CREATE DATABASE <db>` and `SHOW CREATE TIMESERIES <path>`.
fn try_execute_show_create(
    trimmed: &str,
    user: &str,
    auth: &Authorizer,
    schema: &SchemaRegion,
) -> Result<Option<TsExecuteStatementResp>> {
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    if tokens.len() < 4
        || !tokens[0].eq_ignore_ascii_case("SHOW")
        || !tokens[1].eq_ignore_ascii_case("CREATE")
    {
        return Ok(None);
    }

    if tokens[2].eq_ignore_ascii_case("DATABASE") {
        let db = tokens[3];
        let pat = PartialPath::parse(db)?;
        auth.check_tree_privilege(user, &pat, TreePrivilege::ReadSchema)?;
        let dbs = schema.list_databases(&pat);
        if dbs.is_empty() {
            return Err(iotdb_common::IoTDBError::status(
                TSStatusCode::DatabaseNotExist,
                format!("Database '{db}' does not exist"),
            ));
        }
        let names = dbs
            .iter()
            .map(|d| Some(TsValue::Text(Binary::from_str_utf8(d))))
            .collect();
        let ddls = dbs
            .iter()
            .map(|d| {
                Some(TsValue::Text(Binary::from_str_utf8(&format!(
                    "CREATE DATABASE {d}"
                ))))
            })
            .collect();
        return Ok(Some(build_dataset_resp(
            vec![
                ("Database", TSDataType::Text, names),
                ("Create Database", TSDataType::Text, ddls),
            ],
            true,
        )?));
    }

    if tokens[2].eq_ignore_ascii_case("TIMESERIES") {
        let target = tokens[3];
        let pat = PartialPath::parse(target)?;
        auth.check_tree_privilege(user, &pat, TreePrivilege::ReadSchema)?;
        let list = schema.show_timeseries(&pat, false, None)?;
        let names = list
            .iter()
            .map(|s| Some(TsValue::Text(Binary::from_str_utf8(&s.full_path))))
            .collect();
        let ddls = list
            .iter()
            .map(|s| {
                let ddl = format!(
                    "CREATE TIMESERIES {} WITH DATATYPE={}, ENCODING={:?}, COMPRESSOR={:?}",
                    s.full_path,
                    s.data_type.as_java_name(),
                    s.encoding,
                    s.compressor
                );
                Some(TsValue::Text(Binary::from_str_utf8(&ddl)))
            })
            .collect();
        return Ok(Some(build_dataset_resp(
            vec![
                ("Timeseries", TSDataType::Text, names),
                ("Create Timeseries", TSDataType::Text, ddls),
            ],
            true,
        )?));
    }

    Ok(None)
}

/// Upstream `#19581`: Parses and validates a trailing `TZ('<zone>')` clause on `SELECT` statements.
fn strip_tz_clause(trimmed: &str) -> Result<String> {
    let upper = trimmed.to_ascii_uppercase();
    if !upper.starts_with("SELECT ") {
        return Ok(trimmed.to_string());
    }
    if let Some(pos) = upper.rfind(" TZ(") {
        let tz_part = trimmed[pos + 4..].trim();
        if !tz_part.ends_with(')') {
            return Err(iotdb_common::IoTDBError::status(
                TSStatusCode::SqlParseError,
                format!("unterminated TZ() clause in SQL: {trimmed}"),
            ));
        }
        let inner = tz_part[..tz_part.len() - 1]
            .trim()
            .trim_matches('\'')
            .trim_matches('"');
        if inner.is_empty() {
            return Err(iotdb_common::IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "TZ() clause requires a non-empty time zone (e.g. TZ('+08:00') or TZ('UTC'))",
            ));
        }
        return Ok(trimmed[..pos].trim_end().to_string());
    }
    Ok(trimmed.to_string())
}
