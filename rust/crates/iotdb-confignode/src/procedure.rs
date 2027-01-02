// Ported from:
// - iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/procedure/ProcedureExecutor.java
// - iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/procedure/store/ConfigProcedureStore.java
// - iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/procedure/impl/schema/table/CreateTableProcedure.java

use std::fs;
use std::path::Path;
use std::sync::Arc;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_consensus::{ConsensusGroupType, RaftNode, RaftRole};
use parking_lot::Mutex;
use redb::{Database, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};

use crate::partition::PartitionManager;
use crate::state_machine::{encode_command, ClusterCommand, ConfigNodeStateMachine};

const PROC_TABLE: TableDefinition<u64, &str> = TableDefinition::new("procedures");
const PROC_META_TABLE: TableDefinition<&str, u64> = TableDefinition::new("proc_meta");
const NS_DATABASES: &str = "databases";
const NS_TABLES: &str = "tables";
const NS_PROCEDURES: &str = "procedures";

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
        let db = Database::builder()
            .set_cache_size(4 * 1024 * 1024)
            .create(path)
            .map_err(redb_err)?;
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

    /// Persist a procedure record to local `cn_proc.redb` and replicate to ConfigNode Raft
    /// metadata so a newly elected Leader can resume incomplete procedures after Leader failover.
    pub fn persist_record(&self, rec: &ProcedureRecord) -> Result<()> {
        let json = serde_json::to_string(rec).map_err(json_err)?;
        let txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut pt = txn.open_table(PROC_TABLE).map_err(redb_err)?;
            pt.insert(rec.proc_id, json.as_str()).map_err(redb_err)?;
        }
        txn.commit().map_err(redb_err)?;
        self.advance_next_proc_id_at_least(rec.proc_id + 1)?;
        self.sync_record_to_raft(rec, &json);
        Ok(())
    }

    fn sync_record_to_raft(&self, rec: &ProcedureRecord, json: &str) {
        if self.raft.role() != RaftRole::Leader {
            return;
        }
        if let Ok(req) = encode_command(&ClusterCommand::PutMeta {
            namespace: NS_PROCEDURES.into(),
            key: rec.proc_id.to_string(),
            value: json.to_string(),
        }) {
            let _ = self.raft.propose(req);
        }
    }

    fn advance_next_proc_id_at_least(&self, min_next: u64) -> Result<()> {
        let mut guard = self.next_proc_id.lock();
        if *guard < min_next {
            *guard = min_next;
            let txn = self.db.begin_write().map_err(redb_err)?;
            {
                let mut mt = txn.open_table(PROC_META_TABLE).map_err(redb_err)?;
                mt.insert("next_proc_id", *guard).map_err(redb_err)?;
            }
            txn.commit().map_err(redb_err)?;
        }
        Ok(())
    }

    pub fn get_record(&self, proc_id: u64) -> Result<Option<ProcedureRecord>> {
        let local = {
            let rtxn = self.db.begin_read().map_err(redb_err)?;
            let pt = rtxn.open_table(PROC_TABLE).map_err(redb_err)?;
            match pt.get(proc_id).map_err(redb_err)? {
                Some(v) => {
                    Some(serde_json::from_str::<ProcedureRecord>(v.value()).map_err(json_err)?)
                }
                None => None,
            }
        };
        let replicated = self
            .sm
            .get_meta(NS_PROCEDURES, &proc_id.to_string())
            .and_then(|v| serde_json::from_str::<ProcedureRecord>(&v).ok());
        Ok(merge_procedure_record(local, replicated))
    }

    /// Lists all known procedure records (merging local `cn_proc.redb` and Raft-replicated records).
    pub fn list_records(&self) -> Result<Vec<ProcedureRecord>> {
        let mut merged: std::collections::BTreeMap<u64, ProcedureRecord> =
            std::collections::BTreeMap::new();
        {
            let rtxn = self.db.begin_read().map_err(redb_err)?;
            let pt = rtxn.open_table(PROC_TABLE).map_err(redb_err)?;
            for item in pt.iter().map_err(redb_err)? {
                let (_, val) = item.map_err(redb_err)?;
                let rec: ProcedureRecord = serde_json::from_str(val.value()).map_err(json_err)?;
                merged.insert(rec.proc_id, rec);
            }
        }
        for (_, val) in self.sm.list_meta(NS_PROCEDURES) {
            if let Ok(rec) = serde_json::from_str::<ProcedureRecord>(&val) {
                let existing = merged.remove(&rec.proc_id);
                if let Some(best) = merge_procedure_record(existing, Some(rec)) {
                    merged.insert(best.proc_id, best);
                }
            }
        }
        Ok(merged.into_values().collect())
    }

    /// Submit a new procedure and drive its state machine to completion (or rollback on error).
    pub fn submit_and_run(&self, kind: ProcedureKind) -> Result<ProcedureRecord> {
        // Ensure next_proc_id stays strictly above any Raft-replicated procedure from prior Leaders.
        let max_replicated = self
            .sm
            .list_meta(NS_PROCEDURES)
            .keys()
            .filter_map(|k| k.parse::<u64>().ok())
            .max()
            .unwrap_or(0);
        if max_replicated > 0 {
            self.advance_next_proc_id_at_least(max_replicated + 1)?;
        }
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

    /// Recover and resume all incomplete (`Initializing`/`Runnable`) procedures from both local
    /// `cn_proc.redb` and Raft-replicated metadata after a restart or ConfigNode Leader switchover.
    pub fn recover(&self) -> Result<Vec<ProcedureRecord>> {
        let all = self.list_records()?;
        if let Some(max_id) = all.iter().map(|r| r.proc_id).max() {
            self.advance_next_proc_id_at_least(max_id + 1)?;
        }
        let pending: Vec<ProcedureRecord> = all
            .into_iter()
            .filter(|r| {
                matches!(
                    r.state,
                    ProcedureState::Initializing | ProcedureState::Runnable
                )
            })
            .collect();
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
                        let running = self.sm.running_data_nodes().len();
                        if running > 0 {
                            let eff_schema_rf = (*schema_rf).max(1).min(running);
                            let eff_data_rf = (*data_rf).max(1).min(running);
                            if self
                                .partition_mgr
                                .list_regions(&db, ConsensusGroupType::SchemaRegion)
                                .is_empty()
                            {
                                let _ = self.partition_mgr.allocate_region_group(
                                    &db,
                                    ConsensusGroupType::SchemaRegion,
                                    eff_schema_rf,
                                )?;
                            }
                            if self
                                .partition_mgr
                                .list_regions(&db, ConsensusGroupType::DataRegion)
                                .is_empty()
                            {
                                let _ = self.partition_mgr.allocate_region_group(
                                    &db,
                                    ConsensusGroupType::DataRegion,
                                    eff_data_rf,
                                )?;
                            }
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

fn is_terminal_state(state: ProcedureState) -> bool {
    matches!(
        state,
        ProcedureState::Success | ProcedureState::RolledBack | ProcedureState::Failed
    )
}

fn merge_procedure_record(
    local: Option<ProcedureRecord>,
    replicated: Option<ProcedureRecord>,
) -> Option<ProcedureRecord> {
    match (local, replicated) {
        (Some(l), Some(r)) => {
            if is_terminal_state(r.state) && !is_terminal_state(l.state) {
                Some(r)
            } else {
                Some(l)
            }
        }
        (Some(l), None) => Some(l),
        (None, Some(r)) => Some(r),
        (None, None) => None,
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
