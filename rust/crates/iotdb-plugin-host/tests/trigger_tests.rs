use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow_array::{Float64Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use iotdb_common::Result;
use iotdb_plugin_host::{
    FailureStrategy, TriggerEvent, TriggerHandler, TriggerManager, TriggerMetadata, TriggerType,
};

struct CountingTrigger {
    hits: Arc<AtomicUsize>,
    reject: bool,
}

impl TriggerHandler for CountingTrigger {
    fn evaluate(&self, _device_path: &str, _batch: &RecordBatch) -> Result<bool> {
        self.hits.fetch_add(1, Ordering::SeqCst);
        Ok(!self.reject)
    }
}

fn sample_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("time", DataType::Int64, false),
        Field::new("s1", DataType::Float64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![100])),
            Arc::new(Float64Array::from(vec![42.0])),
        ],
    )
    .unwrap()
}

#[test]
fn trigger_before_after_insert_path_matching_and_failure_strategies() {
    let mgr = TriggerManager::new();
    let before_hits = Arc::new(AtomicUsize::new(0));
    let after_hits = Arc::new(AtomicUsize::new(0));

    // 1. Pessimistic BEFORE INSERT trigger on root.sg.**
    mgr.create_trigger(
        TriggerMetadata {
            name: "guard_before".to_string(),
            class_name: "com.example.Guard".to_string(),
            event: TriggerEvent::BeforeInsert,
            trigger_type: TriggerType::Stateless,
            failure_strategy: FailureStrategy::Pessimistic,
            path_pattern: "root.sg.**".to_string(),
            attributes: BTreeMap::new(),
        },
        Arc::new(CountingTrigger {
            hits: Arc::clone(&before_hits),
            reject: true,
        }),
    )
    .unwrap();

    // 2. Optimistic AFTER INSERT trigger on root.sg.**
    mgr.create_trigger(
        TriggerMetadata {
            name: "alert_after".to_string(),
            class_name: "com.example.Alert".to_string(),
            event: TriggerEvent::AfterInsert,
            trigger_type: TriggerType::Stateful,
            failure_strategy: FailureStrategy::Optimistic,
            path_pattern: "root.sg.**".to_string(),
            attributes: BTreeMap::new(),
        },
        Arc::new(CountingTrigger {
            hits: Arc::clone(&after_hits),
            reject: true,
        }),
    )
    .unwrap();

    assert_eq!(mgr.show_triggers().len(), 2);
    let batch = sample_batch();

    // Unrelated path root.other.d1 does NOT fire either trigger.
    let fired = mgr
        .fire(
            TriggerEvent::BeforeInsert,
            "root.other.d1",
            &["s1".into()],
            &batch,
        )
        .unwrap();
    assert_eq!(fired, 0);

    // Pessimistic BEFORE INSERT rejects write on root.sg.d1!
    assert!(mgr
        .fire(
            TriggerEvent::BeforeInsert,
            "root.sg.d1",
            &["s1".into()],
            &batch
        )
        .is_err());
    assert_eq!(before_hits.load(Ordering::SeqCst), 1);

    // Optimistic AFTER INSERT fires and allows write to succeed despite reject=true!
    let fired_after = mgr
        .fire(
            TriggerEvent::AfterInsert,
            "root.sg.d1",
            &["s1".into()],
            &batch,
        )
        .unwrap();
    assert_eq!(fired_after, 1);
    assert_eq!(after_hits.load(Ordering::SeqCst), 1);

    // Drop trigger -> no longer fires.
    mgr.drop_trigger("guard_before").unwrap();
    assert_eq!(mgr.show_triggers().len(), 1);
}
