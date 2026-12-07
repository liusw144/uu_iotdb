use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_consensus::{
    Consensus, ConsensusGroupId, ConsensusRequest, ConsensusResponse, EndPoint, Peer,
    SimpleConsensus, StateMachine,
};
use parking_lot::RwLock;
use tempfile::tempdir;

#[derive(Default)]
struct KvStateMachine {
    map: RwLock<BTreeMap<String, String>>,
}

impl StateMachine for KvStateMachine {
    fn write(&self, req: &ConsensusRequest) -> Result<ConsensusResponse> {
        let s = String::from_utf8_lossy(req.as_bytes());
        let Some((k, v)) = s.split_once('=') else {
            return Ok(ConsensusResponse::err(
                TSStatusCode::IllegalParameter,
                "expected k=v",
            ));
        };
        self.map.write().insert(k.to_string(), v.to_string());
        Ok(ConsensusResponse::ok(None))
    }

    fn read(&self, req: &ConsensusRequest) -> Result<ConsensusResponse> {
        let k = String::from_utf8_lossy(req.as_bytes());
        let val = self.map.read().get(k.as_ref()).cloned();
        Ok(ConsensusResponse::ok(val.map(|v| v.into_bytes())))
    }

    fn take_snapshot(&self, snapshot_dir: &Path) -> Result<()> {
        let json = serde_json::to_string(&*self.map.read())
            .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;
        fs::write(snapshot_dir.join("kv.json"), json)?;
        Ok(())
    }

    fn load_snapshot(&self, snapshot_dir: &Path) -> Result<()> {
        let p = snapshot_dir.join("kv.json");
        if p.exists() {
            let raw = fs::read_to_string(&p)?;
            let loaded: BTreeMap<String, String> = serde_json::from_str(&raw).map_err(|e| {
                IoTDBError::status(TSStatusCode::InternalServerError, e.to_string())
            })?;
            *self.map.write() = loaded;
        }
        Ok(())
    }
}

#[test]
fn simple_consensus_write_read_snapshot_and_restart_recovery() {
    let dir = tempdir().unwrap();
    let gid = ConsensusGroupId::data_region(1);

    {
        let c = SimpleConsensus::new(
            dir.path(),
            Arc::new(|_| Arc::new(KvStateMachine::default())),
        );
        c.start().unwrap();
        let peer = Peer::new(gid, 1, EndPoint::new("127.0.0.1", 10760));
        c.create_local_peer(gid, vec![peer]).unwrap();
        assert!(c.is_leader(gid));

        assert!(c
            .write(gid, ConsensusRequest::new(b"a=1".to_vec()))
            .unwrap()
            .is_ok());
        assert!(c
            .write(gid, ConsensusRequest::new(b"b=2".to_vec()))
            .unwrap()
            .is_ok());
        let r = c.read(gid, ConsensusRequest::new(b"a".to_vec())).unwrap();
        assert_eq!(r.payload.as_deref(), Some(b"1".as_slice()));

        c.trigger_snapshot(gid, true).unwrap();
        c.stop().unwrap();
    }

    // Restart and verify group + snapshot recovered!
    {
        let c = SimpleConsensus::new(
            dir.path(),
            Arc::new(|_| Arc::new(KvStateMachine::default())),
        );
        c.start().unwrap();
        assert!(c.is_leader(gid));
        let r = c.read(gid, ConsensusRequest::new(b"b".to_vec())).unwrap();
        assert_eq!(r.payload.as_deref(), Some(b"2".as_slice()));

        c.delete_local_peer(gid).unwrap();
        assert!(!c.is_leader(gid));
        c.stop().unwrap();
    }
}
