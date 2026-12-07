use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_confignode::{
    ConfigNodeStateMachine, CreateDbStep, CreateTableStep, DataNodeLocation, DataNodeSyncHook,
    DropDbStep, DropTableStep, NodeManager, NoopDataNodeSyncHook, PartitionManager,
    ProcedureExecutor, ProcedureKind, ProcedureRecord, ProcedureState,
    DEFAULT_SERIES_PARTITION_SLOT_NUM,
};
use iotdb_consensus::{ConsensusGroupId, InMemoryRaftRouter, RaftNode, StateMachine};
use tempfile::tempdir;

struct FailingSyncHook {
    fail_create: AtomicBool,
}

impl DataNodeSyncHook for FailingSyncHook {
    fn sync_table_create(&self, _db: &str, _table: &str, _schema_json: &str) -> Result<()> {
        if self.fail_create.load(Ordering::Relaxed) {
            return Err(IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                "injected DataNode sync failure",
            ));
        }
        Ok(())
    }
}

#[test]
fn procedure_ddl_lifecycle_rollback_and_crash_recovery() {
    let dir = tempdir().unwrap();
    let gid = ConsensusGroupId::config_region(0);
    let members: BTreeSet<i32> = [1].into_iter().collect();
    let router = InMemoryRaftRouter::new();
    let sm = Arc::new(ConfigNodeStateMachine::new("procCluster"));
    let raft = Arc::new(
        RaftNode::open(
            1,
            gid,
            dir.path().join("cn1"),
            members,
            Arc::clone(&sm) as Arc<dyn StateMachine>,
            router,
        )
        .unwrap(),
    );
    assert!(raft.campaign().unwrap());

    let nm = NodeManager::new(Arc::clone(&raft), Arc::clone(&sm), 5_000);
    nm.register_data_node(
        DataNodeLocation {
            node_id: 1,
            client_rpc_ip: "127.0.0.1".into(),
            client_rpc_port: 6667,
            internal_ip: "127.0.0.1".into(),
            internal_port: 10730,
            mpp_port: 10740,
            data_consensus_port: 10760,
            schema_consensus_port: 10750,
        },
        4,
        4 * 1024 * 1024 * 1024,
        1000,
    )
    .unwrap();
    let pm = Arc::new(PartitionManager::new(
        Arc::clone(&raft),
        Arc::clone(&sm),
        DEFAULT_SERIES_PARTITION_SLOT_NUM,
        604_800_000,
    ));

    let proc_store = dir.path().join("procedures.redb");
    let hook = Arc::new(FailingSyncHook {
        fail_create: AtomicBool::new(false),
    });

    {
        let exec = ProcedureExecutor::open(
            &proc_store,
            Arc::clone(&raft),
            Arc::clone(&sm),
            Arc::clone(&pm),
            Arc::clone(&hook) as _,
        )
        .unwrap();

        // 1. CreateDatabase -> Success
        let rec = exec
            .submit_and_run(ProcedureKind::CreateDatabase {
                database: "db1".into(),
                ttl_ms: Some(3600000),
                schema_rf: 1,
                data_rf: 1,
                step: CreateDbStep::PersistMeta,
            })
            .unwrap();
        assert_eq!(rec.state, ProcedureState::Success);
        assert!(sm.get_meta("databases", "db1").is_some());

        // 2. CreateTable with injected DataNode failure -> RolledBack & pre-create cleaned!
        hook.fail_create.store(true, Ordering::Relaxed);
        let rec = exec
            .submit_and_run(ProcedureKind::CreateTable {
                database: "db1".into(),
                table: "bad_tbl".into(),
                schema_json: "{\"cols\":[]}".into(),
                step: CreateTableStep::PreCreate,
            })
            .unwrap();
        assert_eq!(rec.state, ProcedureState::RolledBack);
        assert!(sm.get_meta("tables", "db1.bad_tbl").is_none());

        // 3. Simulate crash mid-flight: persist an incomplete CreateTable at SyncToDataNodes
        exec.persist_record(&ProcedureRecord {
            proc_id: 99,
            state: ProcedureState::Runnable,
            kind: ProcedureKind::CreateTable {
                database: "db1".into(),
                table: "recovered_tbl".into(),
                schema_json: "{\"cols\":[\"temp\"]}".into(),
                step: CreateTableStep::SyncToDataNodes,
            },
            error: None,
        })
        .unwrap();
    }

    // 4. Reopen ProcedureExecutor after crash -> recover() finishes proc 99 -> table committed!
    {
        let exec = ProcedureExecutor::open(
            &proc_store,
            Arc::clone(&raft),
            Arc::clone(&sm),
            Arc::clone(&pm),
            Arc::new(NoopDataNodeSyncHook),
        )
        .unwrap();
        let recovered = exec.recover().unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].proc_id, 99);
        assert_eq!(recovered[0].state, ProcedureState::Success);
        assert_eq!(
            sm.get_meta("tables", "db1.recovered_tbl").as_deref(),
            Some("{\"cols\":[\"temp\"]}")
        );

        // 5. DropTable & DropDatabase
        let r_dt = exec
            .submit_and_run(ProcedureKind::DropTable {
                database: "db1".into(),
                table: "recovered_tbl".into(),
                step: DropTableStep::InvalidateDataNodes,
            })
            .unwrap();
        assert_eq!(r_dt.state, ProcedureState::Success);
        assert!(sm.get_meta("tables", "db1.recovered_tbl").is_none());

        let r_dd = exec
            .submit_and_run(ProcedureKind::DropDatabase {
                database: "db1".into(),
                step: DropDbStep::InvalidateDataNodes,
            })
            .unwrap();
        assert_eq!(r_dd.state, ProcedureState::Success);
        assert!(sm.get_meta("databases", "db1").is_none());
    }
}
