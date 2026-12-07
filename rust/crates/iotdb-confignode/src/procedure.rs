// Ported from:
// - iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/procedure/ProcedureExecutor.java
// - iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/procedure/store/ConfigProcedureStore.java
// - iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/procedure/impl/schema/table/CreateTableProcedure.java

use std::fs;
use std::path::Path;
use std::sync::Arc;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_consensus::{ConsensusGroupType, RaftNode};
use parking_lot::Mutex;
use redb::{Database, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};

use crate::partition::PartitionManager;
use crate::state_machine::{encode_command, ClusterCommand, ConfigNodeStateMachine};

const PROC_TABLE: TableDefinition<u64, &str> = TableDefinition::new("procedures");
const PROC_META_TABLE: TableDefinition<&str, u64> = TableDefinition::new("proc_meta");
const NS_DATABASES: &str = "databases";
const NS_TABLES: &str = "tables";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProcedureState {
    Initializing,
    Runnable,
    Success,
    RolledBack,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CreateDbStep {
    PersistMeta,
    AllocateRegions,
    Done,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DropDbStep {
    InvalidateDataNodes,
    DeleteMeta,
    Done,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CreateTableStep {
    PreCreate,
    SyncToDataNodes,
    CommitTable,
    Done,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DropTableStep {
    InvalidateDataNodes,
    CommitDelete,
    Done,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProcedureKind {
    CreateDatabase {
        database: String,
        ttl_ms: Option<i64>,
        schema_rf: usize,
        data_rf: usize,
        step: CreateDbStep,
    },
    DropDatabase {
        database: String,
        step: DropDbStep,
    },
    CreateTable {
        database: String,
        table: String,
        schema_json: String,
        step: CreateTableStep,
    },
    DropTable {
        database: String,
        table: String,
        step: DropTableStep,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcedureRecord {
    pub proc_id: u64,
    pub state: ProcedureState,
    pub kind: ProcedureKind,
    pub error: Option<String>,
}

/// Callback interface for notifying DataNodes during distributed DDL procedures.
pub trait DataNodeSyncHook: Send + Sync {
    fn sync_table_create(&self, _database: &str, _table: &str, _schema_json: &str) -> Result<()> {
        Ok(())
    }
    fn invalidate_table(&self, _database: &str, _table: &str) -> Result<()> {
        Ok(())
    }
    fn invalidate_database(&self, _database: &str) -> Result<()> {
        Ok(())
    }
}

/// Default no-op DataNode sync hook.
pub struct NoopDataNodeSyncHook;
impl DataNodeSyncHook for NoopDataNodeSyncHook {}

/// Crash-recoverable persistent Procedure Executor (`ProcedureExecutor.java`).
pub struct ProcedureExecutor {
    db: Database,
    next_proc_id: Mutex<u64>,
    raft: Arc<RaftNode>,
    sm: Arc<ConfigNodeStateMachine>,
    partition_mgr: Arc<PartitionManager>,
    sync_hook: Arc<dyn DataNodeSyncHook>,
}

impl ProcedureExecutor {
    pub fn open(
        store_path: impl AsRef<Path>,
        raft: Arc<RaftNode>,
        sm: Arc<ConfigNodeStateMachine>,
        partition_mgr: Arc<PartitionManager>,
        sync_hook: Arc<dyn DataNodeSyncHook>,
    ) -> Result<Self> {
        let path = store_path.as_ref();
        if let Some(p) = path.parent() {
            fs::create_dir_all(p)?;
        }
        let db = Database::create(path).map_err(redb_err)?;
        {
            let txn = db.begin_write().map_err(redb_err)?;
            let _ = txn.open_table(PROC_TABLE).map_err(redb_err)?;
            let _ = txn.open_table(PROC_META_TABLE).map_err(redb_err)?;
            txn.commit().map_err(redb_err)?;
        }
        let next_id = {
            let rtxn = db.begin_read().map_err(redb_err)?;
            let mt = rtxn.open_table(PROC_META_TABLE).map_err(redb_err)?;
            mt.get("next_proc_id")
                .map_err(redb_err)?
                .map(|v| v.value())
                .unwrap_or(1)
        };
        Ok(Self {
            db,
            next_proc_id: Mutex::new(next_id),
            raft,
            sm,
            partition_mgr,
            sync_hook,
        })
    }

    /// Persist a procedure record directly (useful for recovery tests and internal checkpoints).
    pub fn persist_record(&self, rec: &ProcedureRecord) -> Result<()> {
        let json = serde_json::to_string(rec).map_err(json_err)?;
        let txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut pt = txn.open_table(PROC_TABLE).map_err(redb_err)?;
            pt.insert(rec.proc_id, json.as_str()).map_err(redb_err)?;
        }
        txn.commit().map_err(redb_err)?;
        Ok(())
    }

    pub fn get_record(&self, proc_id: u64) -> Result<Option<ProcedureRecord>> {
        let rtxn = self.db.begin_read().map_err(redb_err)?;
        let pt = rtxn.open_table(PROC_TABLE).map_err(redb_err)?;
        match pt.get(proc_id).map_err(redb_err)? {
            Some(v) => Ok(Some(serde_json::from_str(v.value()).map_err(json_err)?)),
            None => Ok(None),
        }
    }

    /// Submit a new procedure and drive its state machine to completion (or rollback on error).
    pub fn submit_and_run(&self, kind: ProcedureKind) -> Result<ProcedureRecord> {
        let proc_id = {
            let mut guard = self.next_proc_id.lock();
            let id = *guard;
            *guard += 1;
            let txn = self.db.begin_write().map_err(redb_err)?;
            {
                let mut mt = txn.open_table(PROC_META_TABLE).map_err(redb_err)?;
                mt.insert("next_proc_id", *guard).map_err(redb_err)?;
            }
            txn.commit().map_err(redb_err)?;
            id
        };
        let rec = ProcedureRecord {
            proc_id,
            state: ProcedureState::Runnable,
            kind,
            error: None,
        };
        self.persist_record(&rec)?;
        self.drive(rec)
    }

    /// Recover and resume all incomplete (`Initializing`/`Runnable`) procedures after a restart.
    pub fn recover(&self) -> Result<Vec<ProcedureRecord>> {
        let mut pending = Vec::new();
        {
            let rtxn = self.db.begin_read().map_err(redb_err)?;
            let pt = rtxn.open_table(PROC_TABLE).map_err(redb_err)?;
            for item in pt.iter().map_err(redb_err)? {
                let (_, val) = item.map_err(redb_err)?;
                let rec: ProcedureRecord = serde_json::from_str(val.value()).map_err(json_err)?;
                if matches!(
                    rec.state,
                    ProcedureState::Initializing | ProcedureState::Runnable
                ) {
                    pending.push(rec);
                }
            }
        }
        let mut finished = Vec::with_capacity(pending.len());
        for rec in pending {
            finished.push(self.drive(rec)?);
        }
        Ok(finished)
    }

    fn drive(&self, mut rec: ProcedureRecord) -> Result<ProcedureRecord> {
        loop {
            match self.step_once(&mut rec) {
                Ok(true) => {
                    rec.state = ProcedureState::Success;
                    self.persist_record(&rec)?;
                    return Ok(rec);
                }
                Ok(false) => {
                    self.persist_record(&rec)?;
                }
                Err(e) => {
                    rec.error = Some(e.to_string());
                    let _ = self.rollback(&rec.kind);
                    rec.state = ProcedureState::RolledBack;
                    self.persist_record(&rec)?;
                    return Ok(rec);
                }
            }
        }
    }

    /// Executes one state transition. Returns `Ok(true)` when finished, `Ok(false)` to continue.
    fn step_once(&self, rec: &mut ProcedureRecord) -> Result<bool> {
        match &mut rec.kind {
            ProcedureKind::CreateDatabase {
                database,
                ttl_ms,
                schema_rf,
                data_rf,
                step,
            } => {
                let db = database.to_ascii_lowercase();
                match *step {
                    CreateDbStep::PersistMeta => {
                        let meta_json = serde_json::json!({
                            "database": db,
                            "ttl_ms": ttl_ms,
                            "schema_rf": schema_rf,
                            "data_rf": data_rf,
                        })
                        .to_string();
                        let req = encode_command(&ClusterCommand::PutMeta {
                            namespace: NS_DATABASES.into(),
                            key: db,
                            value: meta_json,
                        })?;
                        self.raft.propose(req)?;
                        *step = CreateDbStep::AllocateRegions;
                        Ok(false)
                    }
                    CreateDbStep::AllocateRegions => {
                        if !self.sm.running_data_nodes().is_empty() {
                            let _ = self.partition_mgr.allocate_region_group(
                                &db,
                                ConsensusGroupType::SchemaRegion,
                                *schema_rf,
                            )?;
                            let _ = self.partition_mgr.allocate_region_group(
                                &db,
                                ConsensusGroupType::DataRegion,
                                *data_rf,
                            )?;
                        }
                        *step = CreateDbStep::Done;
                        Ok(true)
                    }
                    CreateDbStep::Done => Ok(true),
                }
            }
            ProcedureKind::DropDatabase { database, step } => {
                let db = database.to_ascii_lowercase();
                match *step {
                    DropDbStep::InvalidateDataNodes => {
                        self.sync_hook.invalidate_database(&db)?;
                        *step = DropDbStep::DeleteMeta;
                        Ok(false)
                    }
                    DropDbStep::DeleteMeta => {
                        let req = encode_command(&ClusterCommand::DeleteMeta {
                            namespace: NS_DATABASES.into(),
                            key: db,
                        })?;
                        self.raft.propose(req)?;
                        *step = DropDbStep::Done;
                        Ok(true)
                    }
                    DropDbStep::Done => Ok(true),
                }
            }
            ProcedureKind::CreateTable {
                database,
                table,
                schema_json,
                step,
            } => {
                let key = format!(
                    "{}.{}",
                    database.to_ascii_lowercase(),
                    table.to_ascii_lowercase()
                );
                match *step {
                    CreateTableStep::PreCreate => {
                        let pre = format!("PRE_CREATE:{schema_json}");
                        let req = encode_command(&ClusterCommand::PutMeta {
                            namespace: NS_TABLES.into(),
                            key,
                            value: pre,
                        })?;
                        self.raft.propose(req)?;
                        *step = CreateTableStep::SyncToDataNodes;
                        Ok(false)
                    }
                    CreateTableStep::SyncToDataNodes => {
                        self.sync_hook
                            .sync_table_create(database, table, schema_json)?;
                        *step = CreateTableStep::CommitTable;
                        Ok(false)
                    }
                    CreateTableStep::CommitTable => {
                        let req = encode_command(&ClusterCommand::PutMeta {
                            namespace: NS_TABLES.into(),
                            key,
                            value: schema_json.clone(),
                        })?;
                        self.raft.propose(req)?;
                        *step = CreateTableStep::Done;
                        Ok(true)
                    }
                    CreateTableStep::Done => Ok(true),
                }
            }
            ProcedureKind::DropTable {
                database,
                table,
                step,
            } => {
                let key = format!(
                    "{}.{}",
                    database.to_ascii_lowercase(),
                    table.to_ascii_lowercase()
                );
                match *step {
                    DropTableStep::InvalidateDataNodes => {
                        self.sync_hook.invalidate_table(database, table)?;
                        *step = DropTableStep::CommitDelete;
                        Ok(false)
                    }
                    DropTableStep::CommitDelete => {
                        let req = encode_command(&ClusterCommand::DeleteMeta {
                            namespace: NS_TABLES.into(),
                            key,
                        })?;
                        self.raft.propose(req)?;
                        *step = DropTableStep::Done;
                        Ok(true)
                    }
                    DropTableStep::Done => Ok(true),
                }
            }
        }
    }

    fn rollback(&self, kind: &ProcedureKind) -> Result<()> {
        match kind {
            ProcedureKind::CreateTable {
                database, table, ..
            } => {
                let key = format!(
                    "{}.{}",
                    database.to_ascii_lowercase(),
                    table.to_ascii_lowercase()
                );
                let req = encode_command(&ClusterCommand::DeleteMeta {
                    namespace: NS_TABLES.into(),
                    key,
                })?;
                let _ = self.raft.propose(req);
                let _ = self.sync_hook.invalidate_table(database, table);
            }
            ProcedureKind::CreateDatabase { database, .. } => {
                let req = encode_command(&ClusterCommand::DeleteMeta {
                    namespace: NS_DATABASES.into(),
                    key: database.to_ascii_lowercase(),
                })?;
                let _ = self.raft.propose(req);
            }
            _ => {}
        }
        Ok(())
    }
}

fn redb_err<E: std::fmt::Display>(e: E) -> IoTDBError {
    IoTDBError::status(
        TSStatusCode::InternalServerError,
        format!("proc redb error: {e}"),
    )
}

fn json_err<E: std::fmt::Display>(e: E) -> IoTDBError {
    IoTDBError::status(
        TSStatusCode::InternalServerError,
        format!("proc json error: {e}"),
    )
}
