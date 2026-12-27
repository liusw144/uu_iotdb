// Ported from Apache IoTDB 2.0.12:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/statement/metadata/CreateContinuousQueryStatement.java
// - iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/manager/cq/CQScheduleTask.java
//! Continuous Query (CQ) runtime, SQL lifecycle (`CREATE/DROP/SHOW CONTINUOUS QUERIES`),
//! atomic disk persistence, and Tokio periodic scheduler executing `SELECT ... INTO` write-back.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_query::{
    execute_tree_advanced_query_sql, parse_iotdb_duration_ms, TreeDataSource, TreeLastCache,
};
use iotdb_schema::SchemaRegion;
use iotdb_storage::DataRegion;
use iotdb_thrift::client::TsExecuteStatementResp;
use iotdb_thrift::common::TsStatus;
use iotdb_thrift::pilota::FastStr;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tracing::{debug, warn};
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

use crate::auth::{Authorizer, SystemPrivilege};
use crate::rpc::ClientRpcServer;
use crate::storage_engine::StorageEngine;
use crate::tsblock::{TsBlock, TsColumn};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CqTimeoutPolicy {
    Blocked,
    Discard,
}

impl CqTimeoutPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Blocked => "BLOCKED",
            Self::Discard => "DISCARD",
        }
    }
}

/// Persistent Continuous Query definition stored in `<data_dir>/system/cq.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContinuousQueryMeta {
    pub cq_id: String,
    pub every_interval_ms: u64,
    pub every_interval_str: String,
    pub for_interval_ms: Option<u64>,
    pub for_interval_str: Option<String>,
    pub boundary_time: Option<i64>,
    pub timeout_policy: CqTimeoutPolicy,
    pub query_body: String,
    pub created_by: String,
}

struct StorageTreeSource<'a>(&'a StorageEngine);

impl TreeDataSource for StorageTreeSource<'_> {
    fn get_region(&self, database: &str) -> Result<Option<Arc<Mutex<DataRegion>>>> {
        Ok(Some(self.0.get_or_open_tree_region(database)?))
    }
}

/// Manages persistent Continuous Queries and their Tokio background scheduling loops.
pub struct ContinuousQueryRuntime {
    snapshot_path: PathBuf,
    cqs: RwLock<BTreeMap<String, ContinuousQueryMeta>>,
    cancellations: RwLock<BTreeMap<String, watch::Sender<bool>>>,
    executions_total: AtomicU64,
    last_written_rows: AtomicU64,
}

impl Drop for ContinuousQueryRuntime {
    fn drop(&mut self) {
        self.shutdown_all();
    }
}

impl ContinuousQueryRuntime {
    pub fn open(data_dir: &Path) -> Result<Self> {
        let sys_dir = data_dir.join("system");
        let _ = std::fs::create_dir_all(&sys_dir);
        let snapshot_path = sys_dir.join("cq.json");
        let mut cqs = BTreeMap::new();
        if snapshot_path.exists() {
            if let Ok(bytes) = std::fs::read(&snapshot_path) {
                if let Ok(list) = serde_json::from_slice::<Vec<ContinuousQueryMeta>>(&bytes) {
                    for meta in list {
                        cqs.insert(meta.cq_id.to_ascii_lowercase(), meta);
                    }
                }
            }
        }
        Ok(Self {
            snapshot_path,
            cqs: RwLock::new(cqs),
            cancellations: RwLock::new(BTreeMap::new()),
            executions_total: AtomicU64::new(0),
            last_written_rows: AtomicU64::new(0),
        })
    }

    pub fn executions_total(&self) -> u64 {
        self.executions_total.load(Ordering::Relaxed)
    }

    pub fn last_written_rows(&self) -> u64 {
        self.last_written_rows.load(Ordering::Relaxed)
    }

    fn persist_locked(&self, map: &BTreeMap<String, ContinuousQueryMeta>) -> Result<()> {
        let list: Vec<&ContinuousQueryMeta> = map.values().collect();
        let bytes = serde_json::to_vec_pretty(&list).map_err(|e| {
            IoTDBError::status(TSStatusCode::InternalServerError, format!("encode cq: {e}"))
        })?;
        iotdb_common::atomic_write_synced(&self.snapshot_path, &bytes)
    }

    pub fn show_cqs(&self) -> Vec<ContinuousQueryMeta> {
        self.cqs.read().values().cloned().collect()
    }

    pub fn shutdown_all(&self) {
        let senders = std::mem::take(&mut *self.cancellations.write());
        for (_, tx) in senders {
            let _ = tx.send(true);
        }
    }

    /// Registers and persists a CQ, spawning its Tokio periodic loop when a runtime is active.
    pub fn create_cq(
        self: &Arc<Self>,
        meta: ContinuousQueryMeta,
        schema: Arc<SchemaRegion>,
        storage: Arc<StorageEngine>,
        last_cache: Arc<TreeLastCache>,
    ) -> Result<()> {
        let key = meta.cq_id.to_ascii_lowercase();
        {
            let mut guard = self.cqs.write();
            if guard.contains_key(&key) {
                return Err(IoTDBError::status(
                    TSStatusCode::ExecuteStatementError,
                    format!("continuous query '{}' already exists", meta.cq_id),
                ));
            }
            guard.insert(key.clone(), meta.clone());
            self.persist_locked(&guard)?;
        }
        self.spawn_scheduler_for(meta, schema, storage, last_cache);
        Ok(())
    }

    pub fn drop_cq(&self, cq_id: &str) -> Result<()> {
        let key = cq_id.to_ascii_lowercase();
        if let Some(tx) = self.cancellations.write().remove(&key) {
            let _ = tx.send(true);
        }
        let mut guard = self.cqs.write();
        if guard.remove(&key).is_none() {
            return Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("continuous query '{cq_id}' does not exist"),
            ));
        }
        self.persist_locked(&guard)
    }

    /// Starts background schedulers for all persisted CQs (e.g. after DataNode restart).
    pub fn start_all_schedulers(
        self: &Arc<Self>,
        schema: Arc<SchemaRegion>,
        storage: Arc<StorageEngine>,
        last_cache: Arc<TreeLastCache>,
    ) {
        let list = self.show_cqs();
        for meta in list {
            self.spawn_scheduler_for(
                meta,
                Arc::clone(&schema),
                Arc::clone(&storage),
                Arc::clone(&last_cache),
            );
        }
    }

    fn spawn_scheduler_for(
        self: &Arc<Self>,
        meta: ContinuousQueryMeta,
        schema: Arc<SchemaRegion>,
        storage: Arc<StorageEngine>,
        last_cache: Arc<TreeLastCache>,
    ) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let key = meta.cq_id.to_ascii_lowercase();
        let (tx, mut rx) = watch::channel(false);
        if let Some(prev) = self.cancellations.write().insert(key.clone(), tx) {
            let _ = prev.send(true);
        }
        let rt_weak = Arc::downgrade(self);
        let interval = Duration::from_millis(meta.every_interval_ms.max(20));
        handle.spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = rx.changed() => {
                        if *rx.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        if *rx.borrow() {
                            break;
                        }
                        let Some(rt) = rt_weak.upgrade() else {
                            break;
                        };
                        let meta_b = meta.clone();
                        let schema_b = Arc::clone(&schema);
                        let storage_b = Arc::clone(&storage);
                        let lc_b = Arc::clone(&last_cache);
                        let res = tokio::task::spawn_blocking(move || {
                            rt.execute_meta_once(&meta_b, &schema_b, &storage_b, &lc_b)
                        })
                        .await;
                        match res {
                            Ok(Ok(rows)) => {
                                debug!("CQ '{}' executed successfully ({rows} rows)", meta.cq_id);
                            }
                            Ok(Err(e)) => {
                                warn!("CQ '{}' execution failed: {e}", meta.cq_id);
                            }
                            Err(e) => {
                                warn!("CQ '{}' worker join error: {e}", meta.cq_id);
                            }
                        }
                    }
                }
            }
        });
    }

    /// Deterministically runs a single CQ iteration immediately (useful for manual triggers/tests).
    pub fn run_cq_once(
        &self,
        cq_id: &str,
        schema: &SchemaRegion,
        storage: &StorageEngine,
        last_cache: &TreeLastCache,
    ) -> Result<usize> {
        let key = cq_id.to_ascii_lowercase();
        let meta = self.cqs.read().get(&key).cloned().ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("continuous query '{cq_id}' does not exist"),
            )
        })?;
        self.execute_meta_once(&meta, schema, storage, last_cache)
    }

    fn execute_meta_once(
        &self,
        meta: &ContinuousQueryMeta,
        schema: &SchemaRegion,
        storage: &StorageEngine,
        last_cache: &TreeLastCache,
    ) -> Result<usize> {
        let src = StorageTreeSource(storage);
        let rs = execute_tree_advanced_query_sql(&meta.query_body, schema, &src, Some(last_cache))?;
        let n = rs.row_count;
        self.executions_total.fetch_add(1, Ordering::Relaxed);
        self.last_written_rows.store(n as u64, Ordering::Relaxed);
        Ok(n)
    }
}

// ===========================================================================
// CQ SQL Parser & Executor
// ===========================================================================

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CqSqlCommand {
    Create {
        cq_id: String,
        every_interval_ms: u64,
        every_interval_str: String,
        for_interval_ms: Option<u64>,
        for_interval_str: Option<String>,
        boundary_time: Option<i64>,
        timeout_policy: CqTimeoutPolicy,
        query_body: String,
    },
    Drop {
        cq_id: String,
        if_exists: bool,
    },
    Show {
        cq_id: Option<String>,
    },
}

pub fn parse_cq_sql(raw_sql: &str) -> Result<Option<CqSqlCommand>> {
    let trimmed = raw_sql
        .trim_start_matches('\u{feff}')
        .trim()
        .trim_end_matches(';')
        .trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let words: Vec<&str> = trimmed.split_whitespace().collect();
    if words.len() < 3 {
        return Ok(None);
    }
    let w0 = words[0].to_ascii_uppercase();
    let w1 = words[1].to_ascii_uppercase();
    let w2 = words[2].to_ascii_uppercase();

    // SHOW CONTINUOUS QUERIES [<id>]
    if w0 == "SHOW" && w1 == "CONTINUOUS" && (w2 == "QUERIES" || w2 == "QUERY") {
        return Ok(Some(CqSqlCommand::Show {
            cq_id: words.get(3).map(|s| unquote_ident(s)),
        }));
    }

    // DROP CONTINUOUS QUERY [IF EXISTS] <id>
    if w0 == "DROP" && w1 == "CONTINUOUS" && w2 == "QUERY" {
        if words.len() >= 6
            && words[3].eq_ignore_ascii_case("IF")
            && words[4].eq_ignore_ascii_case("EXISTS")
        {
            return Ok(Some(CqSqlCommand::Drop {
                cq_id: unquote_ident(words[5]),
                if_exists: true,
            }));
        }
        let Some(id) = words.get(3) else {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                "expected `DROP CONTINUOUS QUERY [IF EXISTS] <cq_id>`",
            ));
        };
        return Ok(Some(CqSqlCommand::Drop {
            cq_id: unquote_ident(id),
            if_exists: false,
        }));
    }

    // CREATE CONTINUOUS QUERY <id> [RESAMPLE EVERY <dur> [FOR <dur>] [BOUNDARY <ts>]] [TIMEOUT POLICY DISCARD|BLOCKED] BEGIN <select_sql> END
    if w0 == "CREATE" && w1 == "CONTINUOUS" && w2 == "QUERY" {
        let upper = trimmed.to_ascii_uppercase();
        let begin_pos = find_word_outside_quotes(&upper, "BEGIN").ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::SqlParseError,
                "expected `BEGIN <query> END` in CREATE CONTINUOUS QUERY",
            )
        })?;
        let end_pos = rfind_word_outside_quotes(&upper, "END").ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::SqlParseError,
                "expected closing `END` in CREATE CONTINUOUS QUERY",
            )
        })?;
        if end_pos <= begin_pos + 5 {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                "empty query body between BEGIN and END",
            ));
        }
        let query_body = trimmed[begin_pos + 5..end_pos]
            .trim()
            .trim_end_matches(';')
            .trim()
            .to_string();
        if query_body.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                "empty query body in CREATE CONTINUOUS QUERY",
            ));
        }

        let header = trimmed[..begin_pos].trim();
        let hwords: Vec<&str> = header.split_whitespace().collect();
        if hwords.len() < 4 {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                "missing cq_id in CREATE CONTINUOUS QUERY",
            ));
        }
        let cq_id = unquote_ident(hwords[3]);
        let mut every_interval_ms: u64 = 1_000;
        let mut every_interval_str = "1s".to_string();
        let mut for_interval_ms: Option<u64> = None;
        let mut for_interval_str: Option<String> = None;
        let mut boundary_time: Option<i64> = None;
        let mut timeout_policy = CqTimeoutPolicy::Blocked;

        let mut i = 4usize;
        while i < hwords.len() {
            let kw = hwords[i].to_ascii_uppercase();
            match kw.as_str() {
                "RESAMPLE" => {
                    i += 1;
                }
                "EVERY" => {
                    let raw = hwords.get(i + 1).ok_or_else(|| {
                        IoTDBError::status(TSStatusCode::SqlParseError, "missing EVERY duration")
                    })?;
                    every_interval_str = (*raw).to_string();
                    every_interval_ms = parse_duration_u64(raw)?;
                    i += 2;
                }
                "FOR" => {
                    let raw = hwords.get(i + 1).ok_or_else(|| {
                        IoTDBError::status(TSStatusCode::SqlParseError, "missing FOR duration")
                    })?;
                    for_interval_str = Some((*raw).to_string());
                    for_interval_ms = Some(parse_duration_u64(raw)?);
                    i += 2;
                }
                "BOUNDARY" => {
                    let raw = hwords.get(i + 1).ok_or_else(|| {
                        IoTDBError::status(TSStatusCode::SqlParseError, "missing BOUNDARY value")
                    })?;
                    boundary_time = Some(raw.parse::<i64>().map_err(|_| {
                        IoTDBError::status(
                            TSStatusCode::SqlParseError,
                            format!("invalid BOUNDARY timestamp '{raw}'"),
                        )
                    })?);
                    i += 2;
                }
                "TIMEOUT"
                    if hwords
                        .get(i + 1)
                        .is_some_and(|w| w.eq_ignore_ascii_case("POLICY")) =>
                {
                    let pol = hwords.get(i + 2).ok_or_else(|| {
                        IoTDBError::status(
                            TSStatusCode::SqlParseError,
                            "missing TIMEOUT POLICY value",
                        )
                    })?;
                    timeout_policy = if pol.eq_ignore_ascii_case("DISCARD") {
                        CqTimeoutPolicy::Discard
                    } else {
                        CqTimeoutPolicy::Blocked
                    };
                    i += 3;
                }
                _ => {
                    i += 1;
                }
            }
        }

        return Ok(Some(CqSqlCommand::Create {
            cq_id,
            every_interval_ms,
            every_interval_str,
            for_interval_ms,
            for_interval_str,
            boundary_time,
            timeout_policy,
            query_body,
        }));
    }

    Ok(None)
}

fn check_cq_privilege(
    auth: &Authorizer,
    audit: &crate::guard::AuditLogger,
    user: &str,
    cmd: &CqSqlCommand,
    raw_sql: &str,
) -> Result<()> {
    let allowed: &[SystemPrivilege] = match cmd {
        CqSqlCommand::Show { .. } => &[
            SystemPrivilege::UseCq,
            SystemPrivilege::System,
            SystemPrivilege::Maintain,
            SystemPrivilege::Audit,
        ],
        CqSqlCommand::Create { .. } | CqSqlCommand::Drop { .. } => &[
            SystemPrivilege::UseCq,
            SystemPrivilege::System,
            SystemPrivilege::Maintain,
        ],
    };
    if allowed
        .iter()
        .any(|&p| auth.check_system_privilege(user, p).is_ok())
    {
        Ok(())
    } else {
        audit.record(user, "CQ_SQL", raw_sql, TSStatusCode::NoPermission);
        Err(IoTDBError::status(
            TSStatusCode::NoPermission,
            format!("user '{user}' lacks system privilege for Continuous Query SQL"),
        ))
    }
}

/// Executes Continuous Query SQL (`CREATE/DROP/SHOW CONTINUOUS QUERIES`) with RBAC & audit log.
pub fn try_execute_cq_sql(
    server: &ClientRpcServer,
    raw_sql: &str,
    username: &str,
    is_table: bool,
) -> Option<TsExecuteStatementResp> {
    let cmd = match parse_cq_sql(raw_sql) {
        Ok(Some(c)) => c,
        Ok(None) => return None,
        Err(e) => return Some(sql_err_resp(e.status_code(), e.to_string())),
    };
    if let Err(e) = check_cq_privilege(&server.auth, &server.audit, username, &cmd, raw_sql) {
        return Some(sql_err_resp(e.status_code(), e.to_string()));
    }
    let is_mut = matches!(cmd, CqSqlCommand::Create { .. } | CqSqlCommand::Drop { .. });
    let res = execute_cq_cmd(server, cmd, username, is_table);
    if is_mut {
        let code = match &res {
            Ok(r) => {
                TSStatusCode::from_code(r.status.code).unwrap_or(TSStatusCode::InternalServerError)
            }
            Err(e) => e.status_code(),
        };
        server.audit.record(username, "CQ_SQL", raw_sql, code);
    }
    Some(match res {
        Ok(r) => r,
        Err(e) => sql_err_resp(e.status_code(), e.to_string()),
    })
}

fn execute_cq_cmd(
    server: &ClientRpcServer,
    cmd: CqSqlCommand,
    username: &str,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    match cmd {
        CqSqlCommand::Create {
            cq_id,
            every_interval_ms,
            every_interval_str,
            for_interval_ms,
            for_interval_str,
            boundary_time,
            timeout_policy,
            query_body,
        } => {
            let meta = ContinuousQueryMeta {
                cq_id,
                every_interval_ms,
                every_interval_str,
                for_interval_ms,
                for_interval_str,
                boundary_time,
                timeout_policy,
                query_body,
                created_by: username.to_string(),
            };
            server.cq_runtime.create_cq(
                meta,
                Arc::clone(&server.tree_schema),
                Arc::clone(&server.storage),
                Arc::clone(&server.tree_last_cache),
            )?;
            Ok(ok_empty(is_table))
        }
        CqSqlCommand::Drop { cq_id, if_exists } => match server.cq_runtime.drop_cq(&cq_id) {
            Ok(()) => Ok(ok_empty(is_table)),
            Err(_) if if_exists => Ok(ok_empty(is_table)),
            Err(e) => Err(e),
        },
        CqSqlCommand::Show { cq_id } => {
            let mut list = server.cq_runtime.show_cqs();
            if let Some(ref f) = cq_id {
                list.retain(|c| c.cq_id.eq_ignore_ascii_case(f));
            }
            let mut ids = Vec::with_capacity(list.len());
            let mut queries = Vec::with_capacity(list.len());
            let mut states = Vec::with_capacity(list.len());
            let mut everys = Vec::with_capacity(list.len());
            let mut fors = Vec::with_capacity(list.len());
            let mut policies = Vec::with_capacity(list.len());
            for c in list {
                ids.push(Some(text_val(&c.cq_id)));
                queries.push(Some(text_val(&c.query_body)));
                states.push(Some(text_val("ACTIVE")));
                everys.push(Some(text_val(&c.every_interval_str)));
                fors.push(Some(text_val(
                    c.for_interval_str
                        .as_deref()
                        .unwrap_or(&c.every_interval_str),
                )));
                policies.push(Some(text_val(c.timeout_policy.as_str())));
            }
            build_dataset(
                vec![
                    ("CQId", TSDataType::Text, ids),
                    ("Query", TSDataType::Text, queries),
                    ("State", TSDataType::Text, states),
                    ("EveryInterval", TSDataType::Text, everys),
                    ("ForInterval", TSDataType::Text, fors),
                    ("TimeoutPolicy", TSDataType::Text, policies),
                ],
                is_table,
            )
        }
    }
}

fn parse_duration_u64(raw: &str) -> Result<u64> {
    let s = raw.trim();
    if let Ok(ms) = s.parse::<u64>() {
        return Ok(ms.max(1));
    }
    let ms = parse_iotdb_duration_ms(s).map_err(|_| {
        IoTDBError::status(
            TSStatusCode::SqlParseError,
            format!("invalid CQ duration '{raw}'"),
        )
    })?;
    if ms <= 0 {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            format!("CQ duration must be positive: '{raw}'"),
        ));
    }
    Ok(ms as u64)
}

fn find_word_outside_quotes(upper: &str, word: &str) -> Option<usize> {
    let bytes = upper.as_bytes();
    let wbytes = word.as_bytes();
    let mut quote: Option<u8> = None;
    for i in 0..bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                quote = None;
            }
            continue;
        }
        if matches!(b, b'\'' | b'"' | b'`') {
            quote = Some(b);
            continue;
        }
        if i + wbytes.len() <= bytes.len() && &bytes[i..i + wbytes.len()] == wbytes {
            let left_ok = i == 0 || !bytes[i - 1].is_ascii_alphanumeric();
            let right_ok =
                i + wbytes.len() == bytes.len() || !bytes[i + wbytes.len()].is_ascii_alphanumeric();
            if left_ok && right_ok {
                return Some(i);
            }
        }
    }
    None
}

fn rfind_word_outside_quotes(upper: &str, word: &str) -> Option<usize> {
    let bytes = upper.as_bytes();
    let wbytes = word.as_bytes();
    let mut quote: Option<u8> = None;
    let mut last = None;
    for i in 0..bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                quote = None;
            }
            continue;
        }
        if matches!(b, b'\'' | b'"' | b'`') {
            quote = Some(b);
            continue;
        }
        if i + wbytes.len() <= bytes.len() && &bytes[i..i + wbytes.len()] == wbytes {
            let left_ok = i == 0 || !bytes[i - 1].is_ascii_alphanumeric();
            let right_ok =
                i + wbytes.len() == bytes.len() || !bytes[i + wbytes.len()].is_ascii_alphanumeric();
            if left_ok && right_ok {
                last = Some(i);
            }
        }
    }
    last
}

fn unquote_ident(s: &str) -> String {
    let t = s.trim();
    if t.len() >= 2
        && ((t.starts_with('\'') && t.ends_with('\''))
            || (t.starts_with('"') && t.ends_with('"'))
            || (t.starts_with('`') && t.ends_with('`')))
    {
        t[1..t.len() - 1].to_string()
    } else {
        t.to_string()
    }
}

fn text_val(s: &str) -> TsValue {
    TsValue::Text(Binary::from_str_utf8(s))
}

fn ok_empty(is_table: bool) -> TsExecuteStatementResp {
    TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        table_model: Some(is_table),
        ..Default::default()
    }
}

fn sql_err_resp(code: TSStatusCode, msg: String) -> TsExecuteStatementResp {
    TsExecuteStatementResp {
        status: TsStatus {
            code: code.code(),
            message: Some(FastStr::from(msg)),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn build_dataset(
    cols: Vec<(&'static str, TSDataType, Vec<Option<TsValue>>)>,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    let n_rows = cols.first().map(|c| c.2.len()).unwrap_or(0);
    let col_names: Vec<FastStr> = cols.iter().map(|(n, _, _)| FastStr::from(*n)).collect();
    let type_names: Vec<FastStr> = cols
        .iter()
        .map(|(_, dt, _)| FastStr::from(dt.as_java_name()))
        .collect();
    let ts_cols: Vec<TsColumn> = cols
        .into_iter()
        .map(|(_, dt, vals)| TsColumn::new(dt, vals))
        .collect();
    let frame = if n_rows > 0 {
        let blk = TsBlock::new(vec![0; n_rows], ts_cols)?;
        vec![Bytes::from(blk.serialize_to_bytes()?)]
    } else {
        Vec::new()
    };
    Ok(TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        query_id: Some(1),
        columns: Some(col_names),
        data_type_list: Some(type_names),
        ignore_time_stamp: Some(true),
        query_result: Some(frame),
        more_data: Some(false),
        table_model: Some(is_table),
        ..Default::default()
    })
}
