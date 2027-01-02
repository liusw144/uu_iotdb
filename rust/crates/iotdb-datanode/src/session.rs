// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/session/SessionManager.java#SessionManager
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/session/ClientSession.java#ClientSession

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use iotdb_common::security::random_session_id;
use iotdb_common::{IoTDBError, Result, TSStatusCode};
use parking_lot::RwLock;

use crate::auth::Authorizer;

/// SQL dialect negotiated in `openSession` (`configuration["sql_dialect"]`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlDialect {
    Tree,
    Table,
}

impl SqlDialect {
    pub fn parse(s: &str) -> Self {
        if s.eq_ignore_ascii_case("table") {
            Self::Table
        } else {
            Self::Tree
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Tree => "tree",
            Self::Table => "table",
        }
    }
}

/// Maximum number of prepared statements retained per client session to prevent memory abuse.
pub const MAX_PREPARED_STATEMENTS_PER_SESSION: usize = 256;

/// Stored server-side prepared statement metadata scoped to a single [`ClientSession`].
#[derive(Debug, Clone)]
pub struct PreparedStmtEntry {
    pub name: String,
    pub sql: String,
    pub parameter_count: usize,
}

/// Active client session state (`ClientSession.java`).
#[derive(Debug, Clone)]
pub struct ClientSession {
    pub session_id: i64,
    pub username: String,
    pub zone_id: String,
    pub sql_dialect: SqlDialect,
    pub database: Option<String>,
    pub statement_ids: HashSet<i64>,
}

/// Thread-safe session registry (`SessionManager.java`).
pub struct SessionManager {
    next_statement_id: AtomicI64,
    sessions: RwLock<HashMap<i64, ClientSession>>,
    login_times: RwLock<HashMap<i64, i64>>,
    prepared_statements: RwLock<HashMap<i64, HashMap<String, PreparedStmtEntry>>>,
    auth: Option<Arc<Authorizer>>,
}

impl Default for SessionManager {
    fn default() -> Self {
        Self::new()
    }
}

impl SessionManager {
    pub fn new() -> Self {
        Self {
            next_statement_id: AtomicI64::new(1),
            sessions: RwLock::new(HashMap::new()),
            login_times: RwLock::new(HashMap::new()),
            prepared_statements: RwLock::new(HashMap::new()),
            auth: None,
        }
    }

    /// Creates a `SessionManager` backed by a live RBAC [`Authorizer`] so all `open_session`
    /// calls enforce real users, rotated passwords, and persistent auth state.
    pub fn with_authorizer(auth: Arc<Authorizer>) -> Self {
        Self {
            next_statement_id: AtomicI64::new(1),
            sessions: RwLock::new(HashMap::new()),
            login_times: RwLock::new(HashMap::new()),
            prepared_statements: RwLock::new(HashMap::new()),
            auth: Some(auth),
        }
    }

    /// Authenticates `username`/`password` via the wired [`Authorizer`] (falling back to
    /// `root`/`root` only when constructed standalone via `SessionManager::new()`) and creates a
    /// new session.
    pub fn open_session(
        &self,
        username: &str,
        password: Option<&str>,
        zone_id: &str,
        sql_dialect: SqlDialect,
        database: Option<String>,
    ) -> Result<i64> {
        let pwd = password.unwrap_or("");
        if let Some(ref auth) = self.auth {
            auth.authenticate(username, pwd)?;
        } else if username != "root" || pwd != "root" {
            return Err(IoTDBError::status(
                TSStatusCode::WrongLoginPassword,
                "Authentication failed: invalid username or password",
            ));
        }
        Ok(self.create_authenticated_session(username, zone_id, sql_dialect, database))
    }

    /// Registers a session after external RBAC [`crate::auth::Authorizer`] verification has succeeded.
    /// Uses a cryptographically secure random 64-bit positive session ID to prevent prediction/hijacking.
    pub fn create_authenticated_session(
        &self,
        username: &str,
        zone_id: &str,
        sql_dialect: SqlDialect,
        database: Option<String>,
    ) -> i64 {
        let login_time_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let mut sessions = self.sessions.write();
        let mut session_id = random_session_id();
        while sessions.contains_key(&session_id) {
            session_id = random_session_id();
        }
        let session = ClientSession {
            session_id,
            username: username.to_string(),
            zone_id: if zone_id.is_empty() {
                "UTC".to_string()
            } else {
                zone_id.to_string()
            },
            sql_dialect,
            database,
            statement_ids: HashSet::new(),
        };
        sessions.insert(session_id, session);
        drop(sessions);
        self.login_times.write().insert(session_id, login_time_ms);
        session_id
    }

    pub fn session_login_time_ms(&self, session_id: i64) -> i64 {
        self.login_times
            .read()
            .get(&session_id)
            .copied()
            .unwrap_or(0)
    }

    pub fn close_session(&self, session_id: i64) -> Result<()> {
        self.sessions.write().remove(&session_id);
        self.login_times.write().remove(&session_id);
        self.prepared_statements.write().remove(&session_id);
        Ok(())
    }

    /// Immediately revokes all active sessions belonging to `username` (invoked on `DROP USER`
    /// and `ALTER USER` password rotation) and returns the revoked session IDs.
    pub fn revoke_user_sessions(&self, username: &str) -> Vec<i64> {
        self.revoke_user_sessions_except(username, None)
    }

    /// Revokes all active sessions of `username`, optionally preserving `preserve_session_id`
    /// (used when a user rotates their own password so their other sessions are terminated).
    pub fn revoke_user_sessions_except(
        &self,
        username: &str,
        preserve_session_id: Option<i64>,
    ) -> Vec<i64> {
        let mut sessions = self.sessions.write();
        let revoked: Vec<i64> = sessions
            .iter()
            .filter(|(&id, s)| s.username == username && Some(id) != preserve_session_id)
            .map(|(&id, _)| id)
            .collect();
        for &sid in &revoked {
            sessions.remove(&sid);
        }
        drop(sessions);
        if !revoked.is_empty() {
            let mut lts = self.login_times.write();
            let mut prepared = self.prepared_statements.write();
            for &sid in &revoked {
                lts.remove(&sid);
                prepared.remove(&sid);
            }
        }
        revoked
    }

    /// Removes a closed statement ID from `session_id`'s tracked statement set.
    pub fn remove_statement_id(&self, session_id: i64, statement_id: i64) {
        if let Some(sess) = self.sessions.write().get_mut(&session_id) {
            sess.statement_ids.remove(&statement_id);
        }
    }

    pub fn request_statement_id(&self, session_id: i64) -> Result<i64> {
        let mut map = self.sessions.write();
        let sess = map.get_mut(&session_id).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::NotLogin,
                format!("session {session_id} is not logged in"),
            )
        })?;
        let stmt_id = self.next_statement_id.fetch_add(1, Ordering::Relaxed);
        sess.statement_ids.insert(stmt_id);
        Ok(stmt_id)
    }

    pub fn get_time_zone(&self, session_id: i64) -> Result<String> {
        let map = self.sessions.read();
        let sess = map.get(&session_id).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::NotLogin,
                format!("session {session_id} is not logged in"),
            )
        })?;
        Ok(sess.zone_id.clone())
    }

    pub fn set_time_zone(&self, session_id: i64, zone_id: String) -> Result<()> {
        let mut map = self.sessions.write();
        let sess = map.get_mut(&session_id).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::NotLogin,
                format!("session {session_id} is not logged in"),
            )
        })?;
        sess.zone_id = zone_id;
        Ok(())
    }

    pub fn get_session(&self, session_id: i64) -> Option<ClientSession> {
        self.sessions.read().get(&session_id).cloned()
    }

    pub fn set_database(&self, session_id: i64, database: Option<String>) -> Result<()> {
        let mut map = self.sessions.write();
        let sess = map.get_mut(&session_id).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::NotLogin,
                format!("session {session_id} is not logged in"),
            )
        })?;
        sess.database = database;
        Ok(())
    }

    pub fn active_session_count(&self) -> usize {
        self.sessions.read().len()
    }

    pub fn list_sessions(&self) -> Vec<ClientSession> {
        self.sessions.read().values().cloned().collect()
    }

    /// Registers a prepared statement under `session_id` (enforcing uniqueness and per-session quota).
    pub fn register_prepared_statement(
        &self,
        session_id: i64,
        name: &str,
        sql: String,
        parameter_count: usize,
    ) -> Result<()> {
        if !self.sessions.read().contains_key(&session_id) {
            return Err(IoTDBError::status(
                TSStatusCode::NotLogin,
                format!("session {session_id} is not logged in"),
            ));
        }
        let key = name.trim().to_ascii_lowercase();
        if key.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "prepared statement name cannot be empty",
            ));
        }
        let mut all = self.prepared_statements.write();
        let map = all.entry(session_id).or_default();
        if map.contains_key(&key) {
            return Err(IoTDBError::status(
                TSStatusCode::SemanticError,
                format!("Prepared statement '{name}' already exists"),
            ));
        }
        if map.len() >= MAX_PREPARED_STATEMENTS_PER_SESSION {
            return Err(IoTDBError::status(
                TSStatusCode::MppMemoryNotEnough,
                format!(
                    "Session {session_id} exceeded max prepared statements limit ({MAX_PREPARED_STATEMENTS_PER_SESSION})"
                ),
            ));
        }
        map.insert(
            key,
            PreparedStmtEntry {
                name: name.to_string(),
                sql,
                parameter_count,
            },
        );
        Ok(())
    }

    /// Looks up a prepared statement previously registered on `session_id`.
    pub fn get_prepared_statement(&self, session_id: i64, name: &str) -> Result<PreparedStmtEntry> {
        if !self.sessions.read().contains_key(&session_id) {
            return Err(IoTDBError::status(
                TSStatusCode::NotLogin,
                format!("session {session_id} is not logged in"),
            ));
        }
        let key = name.trim().to_ascii_lowercase();
        self.prepared_statements
            .read()
            .get(&session_id)
            .and_then(|m| m.get(&key))
            .cloned()
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::SemanticError,
                    format!("Prepared statement '{name}' does not exist"),
                )
            })
    }

    /// Removes a prepared statement from `session_id`.
    pub fn deallocate_prepared_statement(&self, session_id: i64, name: &str) -> Result<()> {
        if !self.sessions.read().contains_key(&session_id) {
            return Err(IoTDBError::status(
                TSStatusCode::NotLogin,
                format!("session {session_id} is not logged in"),
            ));
        }
        let key = name.trim().to_ascii_lowercase();
        let removed = self
            .prepared_statements
            .write()
            .get_mut(&session_id)
            .and_then(|m| m.remove(&key));
        if removed.is_none() {
            return Err(IoTDBError::status(
                TSStatusCode::SemanticError,
                format!("Prepared statement '{name}' does not exist"),
            ));
        }
        Ok(())
    }

    /// Returns the number of prepared statements currently held by `session_id`.
    pub fn prepared_statement_count(&self, session_id: i64) -> usize {
        self.prepared_statements
            .read()
            .get(&session_id)
            .map(|m| m.len())
            .unwrap_or(0)
    }
}
