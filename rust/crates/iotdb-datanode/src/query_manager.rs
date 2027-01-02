// Production query governance: server-side paginated query cursors (`fetchResultsV2`),
// active query registry (`SHOW QUERIES` / `KILL QUERY`), and slow query logging.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_thrift::client::{TsExecuteStatementResp, TsFetchResultsResp};
use iotdb_thrift::common::TsStatus;
use parking_lot::Mutex;
use tracing::warn;

use crate::guard::MemoryManager;
use crate::tsblock::{TsBlock, TsColumn};

/// Default idle cursor eviction TTL (5 minutes) to prevent abandoned cursor memory leaks.
pub const DEFAULT_CURSOR_IDLE_TTL: Duration = Duration::from_secs(300);

/// Snapshot of an active server-side query (either currently executing or holding an open
/// paginated cursor) returned by `SHOW QUERIES`.
#[derive(Debug, Clone)]
pub struct ActiveQueryInfo {
    pub query_id: i64,
    pub session_id: i64,
    pub username: String,
    pub sql: String,
    pub elapsed_ms: u64,
    pub remaining_pages: usize,
}

struct RunningQuery {
    query_id: i64,
    session_id: i64,
    username: String,
    sql: String,
    started_at: Instant,
    cancel_flag: Arc<AtomicBool>,
}

/// RAII guard for an in-flight query registered in [`QueryManager`]. Automatically removes the
/// running entry on drop when execution completes or errors.
pub struct RunningQueryGuard<'a> {
    manager: &'a QueryManager,
    query_id: i64,
    cancel_flag: Arc<AtomicBool>,
}

impl RunningQueryGuard<'_> {
    pub fn query_id(&self) -> i64 {
        self.query_id
    }

    pub fn cancel_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.cancel_flag)
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel_flag.load(Ordering::Relaxed)
    }
}

impl Drop for RunningQueryGuard<'_> {
    fn drop(&mut self) {
        self.manager.running.lock().remove(&self.query_id);
    }
}

struct QueryCursor {
    query_id: i64,
    session_id: i64,
    username: String,
    sql: String,
    started_at: Instant,
    last_accessed: Instant,
    remaining_pages: VecDeque<Bytes>,
}

/// Manages server-side paginated query cursors (`fetchResultsV2`), in-flight & cursor active
/// query cancellation (`KILL QUERY`), query execution timeouts (`query_timeout_ms`), memory
/// budget checks, and slow query tracking (`iotdb_rust_slow_queries_total`).
pub struct QueryManager {
    next_query_id: AtomicI64,
    cursors: Mutex<HashMap<i64, QueryCursor>>,
    running: Mutex<HashMap<i64, RunningQuery>>,
    slow_query_threshold_ms: AtomicU64,
    slow_queries_total: AtomicU64,
    query_timeout_ms: AtomicU64,
    timed_out_queries_total: AtomicU64,
}

impl Default for QueryManager {
    fn default() -> Self {
        Self::new(Duration::from_secs(5))
    }
}

impl QueryManager {
    pub fn new(slow_query_threshold: Duration) -> Self {
        Self {
            next_query_id: AtomicI64::new(1),
            cursors: Mutex::new(HashMap::new()),
            running: Mutex::new(HashMap::new()),
            slow_query_threshold_ms: AtomicU64::new(slow_query_threshold.as_millis() as u64),
            slow_queries_total: AtomicU64::new(0),
            query_timeout_ms: AtomicU64::new(60_000),
            timed_out_queries_total: AtomicU64::new(0),
        }
    }

    /// Registers an in-flight query so `SHOW QUERIES` displays it and `KILL QUERY <id>` can
    /// cooperatively cancel execution mid-flight. Also opportunistically evicts expired idle
    /// cursors so abandoned queries never leak memory.
    pub fn register_running_query(
        &self,
        session_id: i64,
        username: &str,
        sql: &str,
    ) -> RunningQueryGuard<'_> {
        self.evict_expired(DEFAULT_CURSOR_IDLE_TTL);
        let qid = self.next_query_id.fetch_add(1, Ordering::Relaxed);
        let cancel_flag = Arc::new(AtomicBool::new(false));
        self.running.lock().insert(
            qid,
            RunningQuery {
                query_id: qid,
                session_id,
                username: username.to_string(),
                sql: sql.to_string(),
                started_at: Instant::now(),
                cancel_flag: Arc::clone(&cancel_flag),
            },
        );
        RunningQueryGuard {
            manager: self,
            query_id: qid,
            cancel_flag,
        }
    }

    pub fn set_slow_query_threshold(&self, threshold: Duration) {
        self.slow_query_threshold_ms
            .store(threshold.as_millis() as u64, Ordering::Relaxed);
    }

    pub fn slow_query_threshold_ms(&self) -> u64 {
        self.slow_query_threshold_ms.load(Ordering::Relaxed)
    }

    /// Configures maximum query execution / cursor lifetime (`Duration::ZERO` disables timeout).
    pub fn set_query_timeout(&self, timeout: Duration) {
        self.query_timeout_ms
            .store(timeout.as_millis() as u64, Ordering::Relaxed);
    }

    pub fn query_timeout_ms(&self) -> u64 {
        self.query_timeout_ms.load(Ordering::Relaxed)
    }

    pub fn slow_queries_total(&self) -> u64 {
        self.slow_queries_total.load(Ordering::Relaxed)
    }

    pub fn timed_out_queries_total(&self) -> u64 {
        self.timed_out_queries_total.load(Ordering::Relaxed)
    }

    /// Enforces `query_timeout_ms` against a completed/in-flight query duration.
    /// Returns `TSStatusCode::QueryTimeout (720)` and increments `timed_out_queries_total` if exceeded.
    pub fn check_timeout(&self, username: &str, sql: &str, elapsed: Duration) -> Result<()> {
        let timeout_ms = self.query_timeout_ms.load(Ordering::Relaxed);
        let elapsed_ms = elapsed.as_millis() as u64;
        if timeout_ms > 0 && elapsed_ms >= timeout_ms {
            self.timed_out_queries_total.fetch_add(1, Ordering::Relaxed);
            warn!(
                username = username,
                elapsed_ms = elapsed_ms,
                timeout_ms = timeout_ms,
                sql = sql,
                "Query timed out and was cancelled"
            );
            return Err(IoTDBError::status(
                TSStatusCode::QueryTimeout,
                format!("query exceeded timeout ({elapsed_ms} ms >= {timeout_ms} ms)"),
            ));
        }
        Ok(())
    }

    /// Reserves the serialized `TsBlock` result size against `MemoryManager` to prevent oversized
    /// query responses from OOM-crashing the DataNode (`TSStatusCode::QueryExecutionMemoryNotEnough = 719`).
    pub fn check_response_memory(
        &self,
        memory: &Arc<MemoryManager>,
        resp: &TsExecuteStatementResp,
    ) -> Result<()> {
        let Some(ref blocks) = resp.query_result else {
            return Ok(());
        };
        let total_bytes: u64 = blocks.iter().map(|b| b.len() as u64).sum();
        if total_bytes == 0 {
            return Ok(());
        }
        let _guard = memory.try_reserve(total_bytes).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::QueryExecutionMemoryNotEnough,
                format!("query result ({total_bytes} bytes) rejected by MemoryManager: {e}"),
            )
        })?;
        Ok(())
    }

    pub fn active_queries_count(&self) -> usize {
        self.cursors.lock().len() + self.running.lock().len()
    }

    /// Records query execution latency and increments `slow_queries_total` + emits a structured
    /// warning when `elapsed` meets or exceeds the configured slow-query threshold.
    pub fn observe_latency(&self, username: &str, sql: &str, elapsed: Duration) {
        let threshold_ms = self.slow_query_threshold_ms.load(Ordering::Relaxed);
        let elapsed_ms = elapsed.as_millis() as u64;
        if threshold_ms > 0 && elapsed_ms >= threshold_ms {
            self.slow_queries_total.fetch_add(1, Ordering::Relaxed);
            warn!(
                username = username,
                elapsed_ms = elapsed_ms,
                threshold_ms = threshold_ms,
                sql = sql,
                "Slow query detected"
            );
        }
    }

    /// Paginates `resp.query_result` into `fetch_size`-row `TsBlock` chunks if the total row count
    /// exceeds `fetch_size`. Page 1 is placed in `resp`, while remaining pages are registered under
    /// a newly allocated `query_id` for subsequent `fetchResultsV2` calls.
    pub fn paginate_response(
        &self,
        session_id: i64,
        username: &str,
        sql: &str,
        fetch_size: Option<i32>,
        resp: &mut TsExecuteStatementResp,
    ) {
        let Some(fs) = fetch_size.filter(|&n| n > 0) else {
            return;
        };
        let page_rows = fs as usize;
        let Some(ref raw_blocks) = resp.query_result else {
            return;
        };
        if raw_blocks.is_empty() {
            return;
        }

        let mut pages: VecDeque<Bytes> = VecDeque::new();
        for raw in raw_blocks {
            match TsBlock::deserialize_from_bytes(raw) {
                Ok(blk) if blk.position_count() > page_rows => {
                    for chunk in split_tsblock(&blk, page_rows) {
                        if let Ok(encoded) = chunk.serialize_to_bytes() {
                            pages.push_back(Bytes::from(encoded));
                        }
                    }
                }
                _ => pages.push_back(raw.clone()),
            }
        }

        if pages.len() <= 1 {
            return;
        }

        let first_page = pages.pop_front().unwrap();
        self.evict_expired(DEFAULT_CURSOR_IDLE_TTL);
        let qid = self.next_query_id.fetch_add(1, Ordering::Relaxed);
        let now = Instant::now();
        self.cursors.lock().insert(
            qid,
            QueryCursor {
                query_id: qid,
                session_id,
                username: username.to_string(),
                sql: sql.to_string(),
                started_at: now,
                last_accessed: now,
                remaining_pages: pages,
            },
        );
        resp.query_id = Some(qid);
        resp.query_result = Some(vec![first_page]);
        resp.more_data = Some(true);
    }

    /// Fetches the next paginated `TsBlock` page for `query_id` (`fetchResultsV2`).
    pub fn fetch_next(&self, query_id: i64) -> TsFetchResultsResp {
        self.fetch_next_checked(None, true, query_id)
    }

    /// Fetches the next paginated `TsBlock` page for `query_id`, enforcing that the cursor belongs
    /// to `session_id` (unless `is_admin` is true).
    pub fn fetch_next_for_session(
        &self,
        session_id: i64,
        is_admin: bool,
        query_id: i64,
    ) -> TsFetchResultsResp {
        self.fetch_next_checked(Some(session_id), is_admin, query_id)
    }

    fn fetch_next_checked(
        &self,
        expected_session_id: Option<i64>,
        is_admin: bool,
        query_id: i64,
    ) -> TsFetchResultsResp {
        let mut guard = self.cursors.lock();
        if let (Some(req_sid), false) = (expected_session_id, is_admin) {
            if let Some(cursor) = guard.get(&query_id) {
                if cursor.session_id != req_sid {
                    return TsFetchResultsResp {
                        status: TsStatus {
                            code: TSStatusCode::NoPermission.code(),
                            message: Some(
                                format!(
                                    "session {req_sid} is not authorized to fetch query {query_id}"
                                )
                                .into(),
                            ),
                            ..Default::default()
                        },
                        has_result_set: false,
                        is_align: true,
                        query_data_set: None,
                        non_align_query_data_set: None,
                        query_result: None,
                        more_data: Some(false),
                    };
                }
            }
        }
        let timeout_ms = self.query_timeout_ms.load(Ordering::Relaxed);
        if let Some(cursor) = guard.get(&query_id) {
            if timeout_ms > 0 && (cursor.started_at.elapsed().as_millis() as u64) >= timeout_ms {
                let expired = guard.remove(&query_id).unwrap();
                self.timed_out_queries_total.fetch_add(1, Ordering::Relaxed);
                return TsFetchResultsResp {
                    status: TsStatus {
                        code: TSStatusCode::QueryTimeout.code(),
                        message: Some(
                            format!(
                                "query {} exceeded timeout ({timeout_ms} ms): {}",
                                expired.query_id, expired.sql
                            )
                            .into(),
                        ),
                        ..Default::default()
                    },
                    has_result_set: false,
                    is_align: true,
                    query_data_set: None,
                    non_align_query_data_set: None,
                    query_result: None,
                    more_data: Some(false),
                };
            }
        }
        let Some(cursor) = guard.get_mut(&query_id) else {
            return TsFetchResultsResp {
                status: TsStatus {
                    code: TSStatusCode::SuccessStatus.code(),
                    ..Default::default()
                },
                has_result_set: false,
                is_align: true,
                query_data_set: None,
                non_align_query_data_set: None,
                query_result: Some(vec![]),
                more_data: Some(false),
            };
        };
        cursor.last_accessed = Instant::now();
        let next = cursor.remaining_pages.pop_front();
        let more = !cursor.remaining_pages.is_empty();
        if !more {
            guard.remove(&query_id);
        }
        match next {
            Some(page) => TsFetchResultsResp {
                status: TsStatus {
                    code: TSStatusCode::SuccessStatus.code(),
                    ..Default::default()
                },
                has_result_set: true,
                is_align: true,
                query_data_set: None,
                non_align_query_data_set: None,
                query_result: Some(vec![page]),
                more_data: Some(more),
            },
            None => TsFetchResultsResp {
                status: TsStatus {
                    code: TSStatusCode::SuccessStatus.code(),
                    ..Default::default()
                },
                has_result_set: false,
                is_align: true,
                query_data_set: None,
                non_align_query_data_set: None,
                query_result: Some(vec![]),
                more_data: Some(false),
            },
        }
    }

    /// Closes and frees a server-side query cursor or cancels an in-flight query (`closeOperation` / `KILL QUERY`).
    pub fn close_query(&self, query_id: i64) -> bool {
        let mut found = self.cursors.lock().remove(&query_id).is_some();
        if let Some(rq) = self.running.lock().get(&query_id) {
            rq.cancel_flag.store(true, Ordering::SeqCst);
            found = true;
        }
        found
    }

    /// Closes `query_id` only if owned by `session_id` (or if `is_admin` is true).
    pub fn close_query_for_session(
        &self,
        session_id: i64,
        is_admin: bool,
        query_id: i64,
    ) -> Result<bool> {
        let mut found = false;
        {
            let mut guard = self.cursors.lock();
            if let Some(cursor) = guard.get(&query_id) {
                if !is_admin && cursor.session_id != session_id {
                    return Err(IoTDBError::status(
                        TSStatusCode::NoPermission,
                        format!("session {session_id} is not authorized to close query {query_id}"),
                    ));
                }
            }
            if guard.remove(&query_id).is_some() {
                found = true;
            }
        }
        {
            let rguard = self.running.lock();
            if let Some(rq) = rguard.get(&query_id) {
                if !is_admin && rq.session_id != session_id {
                    return Err(IoTDBError::status(
                        TSStatusCode::NoPermission,
                        format!(
                            "session {session_id} is not authorized to cancel query {query_id}"
                        ),
                    ));
                }
                rq.cancel_flag.store(true, Ordering::SeqCst);
                found = true;
            }
        }
        Ok(found)
    }

    /// Closes all active query cursors and cancels in-flight queries belonging to `session_id`.
    pub fn close_session_queries(&self, session_id: i64) -> usize {
        let mut count = {
            let mut guard = self.cursors.lock();
            let before = guard.len();
            guard.retain(|_, c| c.session_id != session_id);
            before - guard.len()
        };
        for rq in self.running.lock().values() {
            if rq.session_id == session_id {
                rq.cancel_flag.store(true, Ordering::SeqCst);
                count += 1;
            }
        }
        count
    }

    /// Closes all active query cursors and cancels in-flight queries belonging to `username`.
    pub fn close_user_queries(&self, username: &str) -> usize {
        let mut count = {
            let mut guard = self.cursors.lock();
            let before = guard.len();
            guard.retain(|_, c| c.username != username);
            before - guard.len()
        };
        for rq in self.running.lock().values() {
            if rq.username == username {
                rq.cancel_flag.store(true, Ordering::SeqCst);
                count += 1;
            }
        }
        count
    }

    /// Cancels an active in-flight query or paginated cursor (`KILL QUERY <id>`),
    /// returning `NoSuchQuery` if not found.
    pub fn kill_query(&self, query_id: i64) -> Result<()> {
        if self.close_query(query_id) {
            Ok(())
        } else {
            Err(IoTDBError::status(
                TSStatusCode::NoSuchQuery,
                format!("No such active query: {query_id}"),
            ))
        }
    }

    /// Lists all active server-side queries (`SHOW QUERIES`).
    pub fn list_active_queries(&self) -> Vec<ActiveQueryInfo> {
        self.list_active_queries_for_user("", true)
    }

    /// Lists active server-side queries (both in-flight and open cursors) visible to `username`.
    pub fn list_active_queries_for_user(
        &self,
        username: &str,
        is_admin: bool,
    ) -> Vec<ActiveQueryInfo> {
        let now = Instant::now();
        let mut out: Vec<ActiveQueryInfo> = self
            .cursors
            .lock()
            .values()
            .filter(|c| is_admin || c.username == username)
            .map(|c| ActiveQueryInfo {
                query_id: c.query_id,
                session_id: c.session_id,
                username: c.username.clone(),
                sql: c.sql.clone(),
                elapsed_ms: now.duration_since(c.started_at).as_millis() as u64,
                remaining_pages: c.remaining_pages.len(),
            })
            .collect();
        for rq in self.running.lock().values() {
            if is_admin || rq.username == username {
                out.push(ActiveQueryInfo {
                    query_id: rq.query_id,
                    session_id: rq.session_id,
                    username: rq.username.clone(),
                    sql: rq.sql.clone(),
                    elapsed_ms: now.duration_since(rq.started_at).as_millis() as u64,
                    remaining_pages: 0,
                });
            }
        }
        out.sort_by_key(|q| q.query_id);
        out
    }

    /// Evicts idle query cursors that have not been accessed within `idle_ttl`.
    pub fn evict_expired(&self, idle_ttl: Duration) -> usize {
        let now = Instant::now();
        let mut guard = self.cursors.lock();
        let before = guard.len();
        guard.retain(|_, c| now.duration_since(c.last_accessed) < idle_ttl);
        before - guard.len()
    }
}

/// Splits a [`TsBlock`] into contiguous sub-blocks of at most `page_rows` rows each.
fn split_tsblock(blk: &TsBlock, page_rows: usize) -> Vec<TsBlock> {
    let total = blk.position_count();
    let mut out = Vec::with_capacity(total.div_ceil(page_rows));
    let mut start = 0usize;
    while start < total {
        let end = (start + page_rows).min(total);
        let times = blk.times[start..end].to_vec();
        let columns = blk
            .columns
            .iter()
            .map(|c| TsColumn::new(c.data_type, c.values[start..end].to_vec()))
            .collect();
        if let Ok(sub) = TsBlock::new(times, columns) {
            out.push(sub);
        }
        start = end;
    }
    out
}
