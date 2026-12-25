// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/session/SessionManager.java#SessionManager
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/session/ClientSession.java#ClientSession

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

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
    next_session_id: AtomicI64,
    next_statement_id: AtomicI64,
    sessions: RwLock<HashMap<i64, ClientSession>>,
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
            next_session_id: AtomicI64::new(1),
            next_statement_id: AtomicI64::new(1),
            sessions: RwLock::new(HashMap::new()),
            auth: None,
        }
    }

    /// Creates a `SessionManager` backed by a live RBAC [`Authorizer`] so all `open_session`
    /// calls enforce real users, rotated passwords, and persistent auth state.
    pub fn with_authorizer(auth: Arc<Authorizer>) -> Self {
        Self {
            next_session_id: AtomicI64::new(1),
            next_statement_id: AtomicI64::new(1),
            sessions: RwLock::new(HashMap::new()),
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
    pub fn create_authenticated_session(
        &self,
        username: &str,
        zone_id: &str,
        sql_dialect: SqlDialect,
        database: Option<String>,
    ) -> i64 {
        let session_id = self.next_session_id.fetch_add(1, Ordering::Relaxed);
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
        self.sessions.write().insert(session_id, session);
        session_id
    }

    pub fn close_session(&self, session_id: i64) -> Result<()> {
        self.sessions.write().remove(&session_id);
        Ok(())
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
}
