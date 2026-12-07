use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_plugin_host::{
    DoNothingProcessor, PipeEvent, PipeManager, PipeSink, PipeSource, PipeStatus,
};
use parking_lot::Mutex;
use tempfile::TempDir;

struct InMemorySource {
    events: Vec<PipeEvent>,
}

impl PipeSource for InMemorySource {
    fn poll_events(&self, after_index: u64, max_batch: usize) -> Result<Vec<PipeEvent>> {
        Ok(self
            .events
            .iter()
            .filter(|e| e.commit_index() > after_index)
            .take(max_batch)
            .cloned()
            .collect())
    }
}

struct FlakySink {
    online: AtomicBool,
    received: Mutex<Vec<u64>>,
    fail_on_index: Mutex<Option<u64>>,
}

impl PipeSink for FlakySink {
    fn transfer(&self, event: &PipeEvent) -> Result<()> {
        if !self.online.load(Ordering::SeqCst) {
            return Err(IoTDBError::status(
                TSStatusCode::InternalServerError,
                "network disconnected",
            ));
        }
        let idx = event.commit_index();
        if self.fail_on_index.lock().is_some_and(|f| f == idx) {
            return Err(IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("transient sink failure at commit_index {idx}"),
            ));
        }
        self.received.lock().push(idx);
        Ok(())
    }
}

#[test]
fn pipe_historical_and_realtime_sync_disconnect_recovery_and_exact_once_resume() {
    let dir = TempDir::new().unwrap();
    let source = InMemorySource {
        events: vec![
            PipeEvent::TsFile {
                commit_index: 1,
                database: "root.sg".into(),
                file_name: "100-0-0-0.tsfile".into(),
                file_bytes: b"TsFile000004".to_vec(),
            },
            PipeEvent::Tablet {
                commit_index: 2,
                database: "root.sg".into(),
                device: "root.sg.d1".into(),
                payload: vec![1, 2, 3],
            },
            PipeEvent::Tablet {
                commit_index: 3,
                database: "root.sg".into(),
                device: "root.sg.d1".into(),
                payload: vec![4, 5, 6],
            },
            PipeEvent::Tablet {
                commit_index: 4,
                database: "root.sg".into(),
                device: "root.sg.d2".into(),
                payload: vec![7, 8, 9],
            },
        ],
    };
    let sink = FlakySink {
        online: AtomicBool::new(true),
        received: Mutex::new(Vec::new()),
        fail_on_index: Mutex::new(Some(3)), // Inject disconnect at event #3!
    };

    // Phase 1: Events 1 & 2 succeed; event 3 fails -> checkpoint persists at index 2!
    {
        let mgr = PipeManager::open(dir.path()).unwrap();
        mgr.create_pipe("p_sync", BTreeMap::new(), BTreeMap::new(), BTreeMap::new())
            .unwrap();
        assert_eq!(mgr.show_pipes().len(), 1);

        let err = mgr
            .pump_once("p_sync", &source, &DoNothingProcessor, &sink, 10)
            .unwrap_err();
        assert_eq!(err.status_code(), TSStatusCode::InternalServerError);

        let meta = mgr.get_pipe("p_sync").unwrap();
        assert_eq!(meta.progress.last_committed_index, 2);
        assert_eq!(meta.progress.total_events_transferred, 2);
        assert_eq!(*sink.received.lock(), vec![1, 2]);
    }

    // Phase 2: Network recovers & PipeManager restarts from disk -> resumes from index 2 -> delivers 3 & 4!
    *sink.fail_on_index.lock() = None;
    {
        let recovered = PipeManager::open(dir.path()).unwrap();
        let meta = recovered.get_pipe("p_sync").unwrap();
        assert_eq!(meta.status, PipeStatus::Running);
        assert_eq!(meta.progress.last_committed_index, 2);

        let count = recovered
            .pump_once("p_sync", &source, &DoNothingProcessor, &sink, 10)
            .unwrap();
        assert_eq!(count, 2);
        assert_eq!(*sink.received.lock(), vec![1, 2, 3, 4]); // 0 lost, 0 duplicated!

        let final_meta = recovered.get_pipe("p_sync").unwrap();
        assert_eq!(final_meta.progress.last_committed_index, 4);
        assert_eq!(final_meta.progress.total_events_transferred, 4);

        // STOP & DROP lifecycle.
        recovered.stop_pipe("p_sync").unwrap();
        assert_eq!(
            recovered.get_pipe("p_sync").unwrap().status,
            PipeStatus::Stopped
        );
        assert_eq!(
            recovered
                .pump_once("p_sync", &source, &DoNothingProcessor, &sink, 10)
                .unwrap(),
            0
        );
        recovered.drop_pipe("p_sync").unwrap();
        assert!(recovered.show_pipes().is_empty());
    }
}
