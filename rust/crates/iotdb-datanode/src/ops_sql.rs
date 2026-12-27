// Ported from Apache IoTDB 2.0.12 operational SQL statements:
// - `LOAD '<path>' [ON_SUCCESS='delete|none'] [DATABASE_LEVEL=N] [DATABASE_NAME='<db>']`
// - `SHOW DISK_USAGE [FROM <pattern>]` (lock-free non-blocking)
// - `SET SPACE QUOTA [DISK_SIZE=<size>] [DEVICE_NUM=<n>] [TIMESERIES_NUM=<n>] ON <db1>[, ...]`
// - `UNSET SPACE QUOTA ON <db1>[, ...]`
// - `SHOW SPACE QUOTA [<db1>, ...]`
//! Operational SQL parser & executors for `LOAD`, `SHOW DISK_USAGE`, and `SPACE QUOTA`.

use bytes::Bytes;
use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_schema::SchemaRegion;
use iotdb_thrift::client::TsExecuteStatementResp;
use iotdb_thrift::common::TsStatus;
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

use crate::auth::{Authorizer, SystemPrivilege};
use crate::catalog::{normalize_ident, Catalog};
use crate::load_export::{
    load_tsfile_into_table_with_options, load_tsfile_into_tree_with_options, LoadTsFileOptions,
};
use crate::session::ClientSession;
use crate::storage_engine::{SpaceQuotaRule, StorageEngine};
use crate::tree_write::TreeWriteConfig;
use crate::tsblock::{TsBlock, TsColumn};

/// Handles operational SQL (`LOAD '<tsfile>'`, `SHOW DISK_USAGE`, `SET/UNSET/SHOW SPACE QUOTA`)
/// in Tree SQL dialect. Returns `Ok(Some(resp))` if handled, `Ok(None)` otherwise.
pub fn try_execute_tree_ops_sql(
    raw_sql: &str,
    user: &str,
    auth: &Authorizer,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    write_cfg: &TreeWriteConfig,
) -> Result<Option<TsExecuteStatementResp>> {
    let trimmed = raw_sql.trim().trim_end_matches(';').trim();
    let up = trimmed.to_ascii_uppercase();

    // `LOAD '<path>' [WITH (...)] [ON_SUCCESS='delete|none'] [DATABASE_LEVEL=N] ...`
    if up.starts_with("LOAD ")
        && !up.starts_with("LOAD CONFIGURATION")
        && !up.starts_with("LOAD MODEL ")
    {
        check_ops_priv(auth, user)?;
        let (path_str, opts) = parse_load_tsfile_sql(trimmed)?;
        let _report =
            load_tsfile_into_tree_with_options(path_str, schema, storage, write_cfg, &opts)?;
        return Ok(Some(ok_empty_resp(false)));
    }

    // `SHOW DISK_USAGE [FROM <pattern>]`
    if up == "SHOW DISK_USAGE" || up.starts_with("SHOW DISK_USAGE ") {
        check_ops_priv(auth, user)?;
        let pat_opt = parse_show_disk_usage_pattern(trimmed);
        let entries = storage.compute_disk_usage_nonblocking(pat_opt.as_deref());
        return Ok(Some(build_disk_usage_resp(entries, false)?));
    }

    // `SET SPACE QUOTA ... ON <db1>[, ...]`
    if up.starts_with("SET SPACE QUOTA ") {
        check_ops_priv(auth, user)?;
        let rules = parse_set_space_quota_sql(trimmed, false)?;
        for rule in rules {
            storage.set_space_quota(rule)?;
        }
        return Ok(Some(ok_empty_resp(false)));
    }

    // `UNSET SPACE QUOTA ON <db1>[, ...]`
    if up.starts_with("UNSET SPACE QUOTA ") {
        check_ops_priv(auth, user)?;
        let dbs = parse_unset_space_quota_sql(trimmed, false)?;
        for db in dbs {
            storage.unset_space_quota(&db)?;
        }
        return Ok(Some(ok_empty_resp(false)));
    }

    // `SHOW SPACE QUOTA [<db1>, ...]`
    if up == "SHOW SPACE QUOTA" || up.starts_with("SHOW SPACE QUOTA ") {
        check_ops_priv(auth, user)?;
        let filter_dbs = parse_show_space_quota_dbs(trimmed, false);
        return Ok(Some(build_space_quota_resp(storage, &filter_dbs, false)?));
    }

    Ok(None)
}

/// Handles operational SQL (`LOAD '<tsfile>'`, `SHOW DISK_USAGE`, `SET/UNSET/SHOW SPACE QUOTA`)
/// in Table SQL dialect. Returns `Ok(Some(resp))` if handled, `Ok(None)` otherwise.
pub fn try_execute_table_ops_sql(
    raw_sql: &str,
    session: &ClientSession,
    catalog: &Catalog,
    storage: &StorageEngine,
    auth: Option<&Authorizer>,
    is_table: bool,
) -> Result<Option<TsExecuteStatementResp>> {
    let trimmed = raw_sql
        .trim_start_matches('\u{feff}')
        .trim()
        .trim_end_matches(';')
        .trim();
    let up = trimmed.to_ascii_uppercase();
    let user = &session.username;

    // `LOAD '<path>' ...`
    if up.starts_with("LOAD ")
        && !up.starts_with("LOAD CONFIGURATION")
        && !up.starts_with("LOAD MODEL ")
    {
        if let Some(a) = auth {
            check_ops_priv(a, user)?;
        }
        let (path_str, opts) = parse_load_tsfile_sql(trimmed)?;
        let target_db = opts
            .database_name
            .as_deref()
            .map(normalize_ident)
            .or_else(|| session.database.as_deref().map(normalize_ident))
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::SemanticError,
                    "LOAD in table dialect requires USE <database> or DATABASE_NAME='<db>'",
                )
            })?;
        let _report =
            load_tsfile_into_table_with_options(path_str, &target_db, catalog, storage, &opts)?;
        return Ok(Some(ok_empty_resp(is_table)));
    }

    // `SHOW DISK_USAGE [FROM <pattern>]`
    if up == "SHOW DISK_USAGE" || up.starts_with("SHOW DISK_USAGE ") {
        if let Some(a) = auth {
            check_ops_priv(a, user)?;
        }
        let pat_opt = parse_show_disk_usage_pattern(trimmed);
        let entries = storage.compute_disk_usage_nonblocking(pat_opt.as_deref());
        return Ok(Some(build_disk_usage_resp(entries, is_table)?));
    }

    // `SET SPACE QUOTA ... ON <db1>[, ...]`
    if up.starts_with("SET SPACE QUOTA ") {
        if let Some(a) = auth {
            check_ops_priv(a, user)?;
        }
        let rules = parse_set_space_quota_sql(trimmed, true)?;
        for rule in rules {
            storage.set_space_quota(rule)?;
        }
        return Ok(Some(ok_empty_resp(is_table)));
    }

    // `UNSET SPACE QUOTA ON <db1>[, ...]`
    if up.starts_with("UNSET SPACE QUOTA ") {
        if let Some(a) = auth {
            check_ops_priv(a, user)?;
        }
        let dbs = parse_unset_space_quota_sql(trimmed, true)?;
        for db in dbs {
            storage.unset_space_quota(&db)?;
        }
        return Ok(Some(ok_empty_resp(is_table)));
    }

    // `SHOW SPACE QUOTA [<db1>, ...]`
    if up == "SHOW SPACE QUOTA" || up.starts_with("SHOW SPACE QUOTA ") {
        if let Some(a) = auth {
            check_ops_priv(a, user)?;
        }
        let filter_dbs = parse_show_space_quota_dbs(trimmed, true);
        return Ok(Some(build_space_quota_resp(
            storage,
            &filter_dbs,
            is_table,
        )?));
    }

    Ok(None)
}

fn check_ops_priv(auth: &Authorizer, user: &str) -> Result<()> {
    if auth
        .check_system_privilege(user, SystemPrivilege::Maintain)
        .is_ok()
        || auth
            .check_system_privilege(user, SystemPrivilege::System)
            .is_ok()
    {
        return Ok(());
    }
    Err(IoTDBError::status(
        TSStatusCode::NoPermission,
        format!("User '{user}' lacks MAINTAIN / SYSTEM privilege"),
    ))
}

/// Parses `LOAD '<path>' [WITH (k=v, ...)] [ON_SUCCESS='delete|none'] [DATABASE_LEVEL=N] [DATABASE_NAME='<db>'] [VERIFY=true|false]`.
pub fn parse_load_tsfile_sql(sql: &str) -> Result<(String, LoadTsFileOptions)> {
    let rest = sql["LOAD".len()..].trim();
    let (path_str, after_path) = if let Some(after_q) = rest.strip_prefix('\'') {
        let end = after_q
            .find('\'')
            .ok_or_else(|| syntax_err("unterminated quoted path in LOAD statement"))?;
        (after_q[..end].to_string(), after_q[end + 1..].trim())
    } else if let Some(after_q) = rest.strip_prefix('"') {
        let end = after_q
            .find('"')
            .ok_or_else(|| syntax_err("unterminated quoted path in LOAD statement"))?;
        (after_q[..end].to_string(), after_q[end + 1..].trim())
    } else {
        let mut parts = rest.splitn(2, char::is_whitespace);
        let p = parts.next().unwrap_or("").trim();
        let tail = parts.next().unwrap_or("").trim();
        (p.to_string(), tail)
    };

    if path_str.is_empty() {
        return Err(syntax_err("LOAD missing TsFile path"));
    }

    let mut opts = LoadTsFileOptions::default_verified();
    let mut kv_src = after_path;
    let up_tail = kv_src.to_ascii_uppercase();
    if up_tail.starts_with("WITH") {
        let after_with = kv_src["WITH".len()..].trim();
        kv_src = after_with
            .strip_prefix('(')
            .and_then(|s| s.strip_suffix(')'))
            .unwrap_or(after_with);
    }

    for token in split_kv_entries(kv_src) {
        let Some((k_raw, v_raw)) = token.split_once('=') else {
            continue;
        };
        let k = k_raw
            .trim()
            .trim_matches('\'')
            .trim_matches('"')
            .to_ascii_uppercase();
        let v = v_raw.trim().trim_matches('\'').trim_matches('"').trim();
        match k.as_str() {
            "ON_SUCCESS" | "ON-SUCCESS" => {
                if v.eq_ignore_ascii_case("delete") {
                    opts.on_success_delete = true;
                } else if v.eq_ignore_ascii_case("none") {
                    opts.on_success_delete = false;
                } else {
                    return Err(IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("invalid ON_SUCCESS='{v}' (expected 'delete' or 'none')"),
                    ));
                }
            }
            "DATABASE_LEVEL" | "DATABASE-LEVEL" | "SGLEVEL" => {
                let lvl: usize = v.parse().map_err(|_| {
                    IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("invalid DATABASE_LEVEL '{v}'"),
                    )
                })?;
                opts.database_level = Some(lvl);
            }
            "DATABASE_NAME" | "DATABASE-NAME" | "DATABASE" => {
                opts.database_name = Some(v.to_string());
            }
            "VERIFY" => {
                opts.verify = !v.eq_ignore_ascii_case("false");
            }
            _ => {}
        }
    }

    Ok((path_str, opts))
}

fn parse_show_disk_usage_pattern(sql: &str) -> Option<String> {
    let rest = sql["SHOW DISK_USAGE".len()..].trim();
    if rest.is_empty() {
        return None;
    }
    let up = rest.to_ascii_uppercase();
    let target = if up.starts_with("FROM ") {
        rest["FROM ".len()..].trim()
    } else {
        rest
    };
    let first = target.split_whitespace().next()?.trim();
    if first.is_empty() {
        None
    } else {
        Some(first.trim_matches('"').trim_matches('`').to_string())
    }
}

fn parse_set_space_quota_sql(sql: &str, normalize_db: bool) -> Result<Vec<SpaceQuotaRule>> {
    let rest = sql["SET SPACE QUOTA".len()..].trim();
    let up = rest.to_ascii_uppercase();
    let on_idx = up.rfind(" ON ").ok_or_else(|| {
        syntax_err("expected: SET SPACE QUOTA [DISK_SIZE=<size>] [DEVICE_NUM=<n>] [TIMESERIES_NUM=<n>] ON <db>")
    })?;
    let spec_part = rest[..on_idx].trim();
    let dbs_part = rest[on_idx + " ON ".len()..].trim();
    if dbs_part.is_empty() {
        return Err(syntax_err("SET SPACE QUOTA missing database name after ON"));
    }

    let mut disk_size_limit_bytes = None;
    let mut device_num_limit = None;
    let mut timeseries_num_limit = None;

    for token in split_kv_entries(spec_part) {
        let Some((k_raw, v_raw)) = token.split_once('=') else {
            continue;
        };
        let k = k_raw.trim().to_ascii_uppercase();
        let v = v_raw.trim().trim_matches('\'').trim_matches('"');
        match k.as_str() {
            "DISK_SIZE" => {
                if v.eq_ignore_ascii_case("UNLIMITED") || v == "-1" {
                    disk_size_limit_bytes = None;
                } else {
                    disk_size_limit_bytes = Some(parse_byte_size(v)?);
                }
            }
            "DEVICE_NUM" => {
                if v.eq_ignore_ascii_case("UNLIMITED") || v == "-1" {
                    device_num_limit = None;
                } else {
                    device_num_limit = Some(v.parse::<u64>().map_err(|_| {
                        IoTDBError::status(
                            TSStatusCode::IllegalParameter,
                            format!("invalid DEVICE_NUM '{v}'"),
                        )
                    })?);
                }
            }
            "TIMESERIES_NUM" => {
                if v.eq_ignore_ascii_case("UNLIMITED") || v == "-1" {
                    timeseries_num_limit = None;
                } else {
                    timeseries_num_limit = Some(v.parse::<u64>().map_err(|_| {
                        IoTDBError::status(
                            TSStatusCode::IllegalParameter,
                            format!("invalid TIMESERIES_NUM '{v}'"),
                        )
                    })?);
                }
            }
            other => {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("unsupported SPACE QUOTA property '{other}'"),
                ));
            }
        }
    }

    let mut rules = Vec::new();
    for raw_db in dbs_part.split(',') {
        let clean = raw_db
            .trim()
            .trim_matches('"')
            .trim_matches('`')
            .trim_matches('\'');
        if clean.is_empty() {
            continue;
        }
        let db = if normalize_db {
            normalize_ident(clean)
        } else {
            clean.to_string()
        };
        rules.push(SpaceQuotaRule {
            database: db,
            disk_size_limit_bytes,
            device_num_limit,
            timeseries_num_limit,
        });
    }
    if rules.is_empty() {
        return Err(syntax_err("SET SPACE QUOTA missing database name"));
    }
    Ok(rules)
}

fn parse_unset_space_quota_sql(sql: &str, normalize_db: bool) -> Result<Vec<String>> {
    let rest = sql["UNSET SPACE QUOTA".len()..].trim();
    let up = rest.to_ascii_uppercase();
    let dbs_part = if up.starts_with("ON ") {
        rest["ON ".len()..].trim()
    } else {
        rest
    };
    let dbs: Vec<String> = dbs_part
        .split(',')
        .map(|s| {
            let c = s
                .trim()
                .trim_matches('"')
                .trim_matches('`')
                .trim_matches('\'');
            if normalize_db {
                normalize_ident(c)
            } else {
                c.to_string()
            }
        })
        .filter(|s| !s.is_empty())
        .collect();
    if dbs.is_empty() {
        return Err(syntax_err("UNSET SPACE QUOTA missing database name"));
    }
    Ok(dbs)
}

fn parse_show_space_quota_dbs(sql: &str, normalize_db: bool) -> Vec<String> {
    let rest = sql["SHOW SPACE QUOTA".len()..].trim();
    if rest.is_empty() {
        return Vec::new();
    }
    rest.split(',')
        .map(|s| {
            let c = s
                .trim()
                .trim_matches('"')
                .trim_matches('`')
                .trim_matches('\'');
            if normalize_db {
                normalize_ident(c)
            } else {
                c.to_string()
            }
        })
        .filter(|s| !s.is_empty())
        .collect()
}

/// Parses byte size literals like `1024`, `512B`, `64K`/`64KB`, `10M`/`10MB`, `1G`/`1GB`, `2T`/`2TB`.
pub fn parse_byte_size(raw: &str) -> Result<u64> {
    let s = raw.trim();
    let num_end = s
        .bytes()
        .position(|b| !b.is_ascii_digit())
        .unwrap_or(s.len());
    if num_end == 0 {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("invalid byte size '{raw}'"),
        ));
    }
    let val: u64 = s[..num_end].parse().map_err(|_| {
        IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("invalid byte size number in '{raw}'"),
        )
    })?;
    let unit = s[num_end..].trim().to_ascii_uppercase();
    let mult: u64 = match unit.as_str() {
        "" | "B" => 1,
        "K" | "KB" | "KIB" => 1024,
        "M" | "MB" | "MIB" => 1024 * 1024,
        "G" | "GB" | "GIB" => 1024 * 1024 * 1024,
        "T" | "TB" | "TIB" => 1024 * 1024 * 1024 * 1024,
        other => {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("unsupported size unit '{other}' in '{raw}'"),
            ));
        }
    };
    Ok(val.saturating_mul(mult))
}

fn split_kv_entries(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut quote: Option<char> = None;
    for ch in s.chars() {
        if let Some(q) = quote {
            cur.push(ch);
            if ch == q {
                quote = None;
            }
            continue;
        }
        match ch {
            '\'' | '"' => {
                quote = Some(ch);
                cur.push(ch);
            }
            ',' => {
                if !cur.trim().is_empty() {
                    out.push(cur.trim().to_string());
                }
                cur.clear();
            }
            c if c.is_ascii_whitespace() => {
                // Split on whitespace only if we already have an `=` and a value.
                if cur.contains('=') && !cur.trim_end().ends_with('=') {
                    out.push(cur.trim().to_string());
                    cur.clear();
                } else {
                    cur.push(' ');
                }
            }
            _ => cur.push(ch),
        }
    }
    if !cur.trim().is_empty() {
        out.push(cur.trim().to_string());
    }
    out
}

fn build_disk_usage_resp(
    entries: Vec<crate::storage_engine::DiskUsageEntry>,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    let mut dbs = Vec::with_capacity(entries.len());
    let mut ts_bytes = Vec::with_capacity(entries.len());
    let mut ts_cnts = Vec::with_capacity(entries.len());
    let mut total_bytes = Vec::with_capacity(entries.len());
    for e in entries {
        dbs.push(Some(text_val(&e.database)));
        ts_bytes.push(Some(TsValue::Int64(e.tsfile_bytes as i64)));
        ts_cnts.push(Some(TsValue::Int64(e.tsfile_count as i64)));
        total_bytes.push(Some(TsValue::Int64(e.total_bytes as i64)));
    }
    build_dataset_resp(
        vec![
            ("Database", TSDataType::Text, dbs),
            ("TsFileBytes", TSDataType::Int64, ts_bytes),
            ("TsFileCount", TSDataType::Int64, ts_cnts),
            ("DiskUsage(Bytes)", TSDataType::Int64, total_bytes),
        ],
        is_table,
    )
}

fn build_space_quota_resp(
    storage: &StorageEngine,
    filter_dbs: &[String],
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    let rules = storage.list_space_quotas();
    let mut dbs = Vec::new();
    let mut limits = Vec::new();
    let mut useds = Vec::new();
    let mut dev_lims = Vec::new();
    let mut ts_lims = Vec::new();
    let mut exceeded = Vec::new();

    for r in rules {
        if !filter_dbs.is_empty()
            && !filter_dbs
                .iter()
                .any(|f| f.eq_ignore_ascii_case(&r.database))
        {
            continue;
        }
        let used = storage.database_used_bytes_nonblocking(&r.database);
        let is_over = r.disk_size_limit_bytes.is_some_and(|lim| used >= lim);
        dbs.push(Some(text_val(&r.database)));
        limits.push(Some(text_val(
            &r.disk_size_limit_bytes
                .map(|v| v.to_string())
                .unwrap_or_else(|| "UNLIMITED".to_string()),
        )));
        useds.push(Some(TsValue::Int64(used as i64)));
        dev_lims.push(Some(text_val(
            &r.device_num_limit
                .map(|v| v.to_string())
                .unwrap_or_else(|| "UNLIMITED".to_string()),
        )));
        ts_lims.push(Some(text_val(
            &r.timeseries_num_limit
                .map(|v| v.to_string())
                .unwrap_or_else(|| "UNLIMITED".to_string()),
        )));
        exceeded.push(Some(TsValue::Boolean(is_over)));
    }

    build_dataset_resp(
        vec![
            ("Database", TSDataType::Text, dbs),
            ("DiskSizeLimit(Bytes)", TSDataType::Text, limits),
            ("DiskUsage(Bytes)", TSDataType::Int64, useds),
            ("DeviceNumLimit", TSDataType::Text, dev_lims),
            ("TimeseriesNumLimit", TSDataType::Text, ts_lims),
            ("Exceeded", TSDataType::Boolean, exceeded),
        ],
        is_table,
    )
}

fn syntax_err(msg: impl Into<String>) -> IoTDBError {
    IoTDBError::status(TSStatusCode::SqlParseError, msg)
}

fn text_val(s: &str) -> TsValue {
    TsValue::Text(Binary::from_str_utf8(s))
}

fn ok_empty_resp(is_table: bool) -> TsExecuteStatementResp {
    TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        table_model: is_table.then_some(true),
        ..Default::default()
    }
}

fn build_dataset_resp(
    columns: Vec<(&str, TSDataType, Vec<Option<TsValue>>)>,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    let row_count = columns.first().map(|(_, _, v)| v.len()).unwrap_or(0);
    let col_names = columns
        .iter()
        .map(|(n, _, _)| (*n).to_string().into())
        .collect();
    let data_types = columns
        .iter()
        .map(|(_, dt, _)| dt.as_java_name().to_string().into())
        .collect();
    let idx_map: Vec<i32> = (0..columns.len() as i32).collect();
    let query_result = if row_count == 0 {
        Vec::new()
    } else {
        let ts_cols: Vec<TsColumn> = columns
            .into_iter()
            .map(|(_, dt, vals)| TsColumn::new(dt, vals))
            .collect();
        let blk = TsBlock::new(vec![0i64; row_count], ts_cols)?;
        vec![Bytes::from(blk.serialize_to_bytes()?)]
    };
    Ok(TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        query_id: Some(1),
        columns: Some(col_names),
        data_type_list: Some(data_types),
        ignore_time_stamp: Some(true),
        query_result: Some(query_result),
        more_data: Some(false),
        table_model: is_table.then_some(true),
        column_index2_ts_block_column_index_list: Some(idx_map),
        ..Default::default()
    })
}
