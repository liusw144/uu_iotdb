use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_confignode::{
    spawn_confignode_background_tasks, ConfigControlClient, ConfigControlRequest,
    ConfigControlResponse, ConfigControlServer, ConfigNodeLocation, ConfigNodeStateMachine,
    CreateDbStep, CreateTableStep, DataNodeLocation, DataNodeSyncHook, DropDbStep, DropTableStep,
    NodeManager, NoopDataNodeSyncHook, PartitionManager, ProcedureExecutor, ProcedureKind,
    ProcedureRecord, ProcedureState, DEFAULT_SERIES_PARTITION_SLOT_NUM,
};
use iotdb_consensus::{
    ConsensusGroupId, InMemoryRaftRouter, RaftNode, StateMachine, TcpRaftServer, TcpRaftTransport,
};
use tempfile::tempdir;
use tokio::net::TcpListener;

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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn confignode_3node_procedure_rpc_and_leader_failover_recovery() {
    let dir = tempdir().unwrap();
    let gid = ConsensusGroupId::config_region(0);
    let members: BTreeSet<i32> = [1, 2, 3].into_iter().collect();

    let mut raft_listeners = Vec::new();
    let mut ctrl_listeners = Vec::new();
    let mut raft_addrs = BTreeMap::new();
    let mut ctrl_addrs = BTreeMap::new();
    for id in 1..=3i32 {
        let rl = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cl = TcpListener::bind("127.0.0.1:0").await.unwrap();
        raft_addrs.insert(id, rl.local_addr().unwrap());
        ctrl_addrs.insert(id, cl.local_addr().unwrap().to_string());
        raft_listeners.push((id, rl));
        ctrl_listeners.push((id, cl));
    }
    let configured_cns: Vec<ConfigNodeLocation> = (1..=3i32)
        .map(|id| ConfigNodeLocation {
            node_id: id,
            internal_ip: "127.0.0.1".to_string(),
            internal_port: ctrl_addrs[&id].rsplit_once(':').unwrap().1.parse().unwrap(),
            consensus_port: raft_addrs[&id].port(),
        })
        .collect();

    let mut shutdowns = BTreeMap::new();
    let mut ctrl_srvs = BTreeMap::new();
    let mut proc_execs = BTreeMap::new();
    let mut sms = BTreeMap::new();

    for ((id, rl), (_, cl)) in raft_listeners.into_iter().zip(ctrl_listeners.into_iter()) {
        let transport = Arc::new(TcpRaftTransport::new(Duration::from_millis(900)));
        for (&pid, &raddr) in &raft_addrs {
            if pid != id {
                transport.register_peer(pid, raddr);
            }
        }
        let cn_dir = dir.path().join(format!("cn{id}"));
        let sm = Arc::new(ConfigNodeStateMachine::default());
        let raft = Arc::new(
            RaftNode::open(
                id,
                gid,
                &cn_dir,
                members.clone(),
                Arc::clone(&sm) as Arc<dyn StateMachine>,
                transport,
            )
            .unwrap(),
        );
        let nm = Arc::new(NodeManager::new(Arc::clone(&raft), Arc::clone(&sm), 5000));
        let pm = Arc::new(PartitionManager::new(
            Arc::clone(&raft),
            Arc::clone(&sm),
            DEFAULT_SERIES_PARTITION_SLOT_NUM,
            604_800_000,
        ));
        let proc_exec = Arc::new(
            ProcedureExecutor::open(
                cn_dir.join("cn_proc.redb"),
                Arc::clone(&raft),
                Arc::clone(&sm),
                Arc::clone(&pm),
                Arc::new(NoopDataNodeSyncHook),
            )
            .unwrap(),
        );
        let ctrl = Arc::new(ConfigControlServer::new(
            id,
            Arc::clone(&raft),
            Arc::clone(&sm),
            nm,
            pm,
            ctrl_addrs.clone(),
        ));
        ctrl.attach_procedure_executor(Arc::clone(&proc_exec));

        let (tx, rx) = tokio::sync::watch::channel(false);
        tokio::spawn(TcpRaftServer::serve(rl, Arc::clone(&raft), rx.clone()));
        tokio::spawn(Arc::clone(&ctrl).serve(cl, rx.clone()));
        spawn_confignode_background_tasks(
            Arc::clone(&ctrl),
            configured_cns.clone(),
            Duration::from_millis(150),
            Duration::from_millis(900),
            Duration::from_millis(2400),
            rx,
        );
        shutdowns.insert(id, tx);
        ctrl_srvs.insert(id, ctrl);
        proc_execs.insert(id, proc_exec);
        sms.insert(id, sm);
    }

    let seeds: Vec<String> = ctrl_addrs.values().cloned().collect();
    let mut leader_1 = None;
    for _ in 0..80 {
        if let Ok(ConfigControlResponse::Overview(ov)) =
            ConfigControlClient::call_any(&seeds, &ConfigControlRequest::GetClusterOverview).await
        {
            if let Some(lid) = ov.leader_id {
                leader_1 = Some(lid);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let leader_1 = leader_1.expect("3-node ConfigNode cluster must elect Leader");

    // 1. Submit CREATE DATABASE + CREATE TABLE via ConfigControlClient RPC -> both succeed!
    let r_db = ConfigControlClient::call_any(
        &seeds,
        &ConfigControlRequest::SubmitProcedure {
            kind: ProcedureKind::CreateDatabase {
                database: "prod_db".into(),
                ttl_ms: None,
                schema_rf: 1,
                data_rf: 1,
                step: CreateDbStep::PersistMeta,
            },
        },
    )
    .await
    .unwrap();
    match r_db {
        ConfigControlResponse::Procedure(rec) => assert_eq!(rec.state, ProcedureState::Success),
        other => panic!("unexpected CreateDatabase response: {other:?}"),
    }

    let r_tbl = ConfigControlClient::call_any(
        &seeds,
        &ConfigControlRequest::SubmitProcedure {
            kind: ProcedureKind::CreateTable {
                database: "prod_db".into(),
                table: "t1".into(),
                schema_json: "{\"cols\":[\"temp\"]}".into(),
                step: CreateTableStep::PreCreate,
            },
        },
    )
    .await
    .unwrap();
    match r_tbl {
        ConfigControlResponse::Procedure(rec) => assert_eq!(rec.state, ProcedureState::Success),
        other => panic!("unexpected CreateTable response: {other:?}"),
    }

    // 2. Simulate Leader crash mid-procedure: persist an incomplete `Runnable` CreateTable
    //    procedure (proc_id = 500) on leader_1 (replicated via Raft) then IMMEDIATELY kill leader_1!
    let exec_l1 = Arc::clone(&proc_execs[&leader_1]);
    tokio::task::spawn_blocking(move || {
        exec_l1
            .persist_record(&ProcedureRecord {
                proc_id: 500,
                state: ProcedureState::Runnable,
                kind: ProcedureKind::CreateTable {
                    database: "prod_db".into(),
                    table: "failover_recovered_tbl".into(),
                    schema_json: "{\"cols\":[\"pressure\"]}".into(),
                    step: CreateTableStep::SyncToDataNodes,
                },
                error: None,
            })
            .unwrap();
    })
    .await
    .unwrap();

    // Kill leader_1 -> surviving 2 ConfigNodes must elect leader_2 and auto-recover proc 500!
    let _ = shutdowns[&leader_1].send(true);

    let mut leader_2 = None;
    for _ in 0..80 {
        if let Ok(ConfigControlResponse::Overview(ov)) =
            ConfigControlClient::call_any(&seeds, &ConfigControlRequest::GetClusterOverview).await
        {
            if let Some(lid) = ov.leader_id {
                if lid != leader_1 {
                    leader_2 = Some(lid);
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let leader_2 = leader_2.expect("surviving 2 ConfigNodes must elect a new Leader");
    assert_ne!(leader_2, leader_1);

    // Wait briefly for leader_2's election recovery hook to finish proc 500.
    let mut recovered_ok = false;
    for _ in 0..40 {
        if let Ok(ConfigControlResponse::Procedure(rec)) = ConfigControlClient::call_any(
            &seeds,
            &ConfigControlRequest::GetProcedure { proc_id: 500 },
        )
        .await
        {
            if rec.state == ProcedureState::Success {
                recovered_ok = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(
        recovered_ok,
        "new ConfigNode Leader {leader_2} must automatically recover incomplete procedure 500"
    );
    assert_eq!(
        sms[&leader_2]
            .get_meta("tables", "prod_db.failover_recovered_tbl")
            .as_deref(),
        Some("{\"cols\":[\"pressure\"]}")
    );

    for (_, tx) in shutdowns {
        let _ = tx.send(true);
    }
}
