// Ported from:
// - iotdb-api/trigger-api/src/main/java/org/apache/iotdb/trigger/api/Trigger.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/trigger/executor/TriggerExecutor.java

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use iotdb_common::{IoTDBError, PartialPath, Result, TSStatusCode};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use tracing::warn;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TriggerEvent {
    BeforeInsert,
    AfterInsert,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TriggerType {
    Stateless,
    Stateful,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FailureStrategy {
    Optimistic,
    Pessimistic,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TriggerMetadata {
    pub name: String,
    pub class_name: String,
    pub event: TriggerEvent,
    pub trigger_type: TriggerType,
    pub failure_strategy: FailureStrategy,
    pub path_pattern: String,
    pub attributes: BTreeMap<String, String>,
}

/// Callback trait implemented by native or JVM-bridged triggers (`Trigger.java`).
pub trait TriggerHandler: Send + Sync {
    fn on_create(&self, _attributes: &BTreeMap<String, String>) -> Result<()> {
        Ok(())
    }
    fn on_drop(&self) -> Result<()> {
        Ok(())
    }
    /// Evaluates incoming write batch. Returning `Ok(false)` or `Err(_)` signals trigger failure.
    fn evaluate(&self, device_path: &str, batch: &RecordBatch) -> Result<bool>;
}

struct TriggerEntry {
    meta: TriggerMetadata,
    pattern: PartialPath,
    handler: Arc<dyn TriggerHandler>,
}

/// Manages `CREATE / DROP / SHOW TRIGGERS` and executes write-pipeline hooks.
#[derive(Default)]
pub struct TriggerManager {
    triggers: RwLock<BTreeMap<String, TriggerEntry>>,
}

impl TriggerManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn create_trigger(
        &self,
        meta: TriggerMetadata,
        handler: Arc<dyn TriggerHandler>,
    ) -> Result<()> {
        let pattern = PartialPath::parse(&meta.path_pattern)?;
        let key = meta.name.to_ascii_lowercase();
        let mut guard = self.triggers.write();
        if guard.contains_key(&key) {
            return Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("trigger '{}' already exists", meta.name),
            ));
        }
        handler.on_create(&meta.attributes)?;
        guard.insert(
            key,
            TriggerEntry {
                meta,
                pattern,
                handler,
            },
        );
        Ok(())
    }

    pub fn drop_trigger(&self, name: &str) -> Result<()> {
        let key = name.to_ascii_lowercase();
        let entry = self.triggers.write().remove(&key).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("trigger '{name}' does not exist"),
            )
        })?;
        entry.handler.on_drop()
    }

    pub fn show_triggers(&self) -> Vec<TriggerMetadata> {
        self.triggers
            .read()
            .values()
            .map(|e| e.meta.clone())
            .collect()
    }

    /// Fires all triggers registered for `event` whose `path_pattern` matches any
    /// `device_path.<measurement>`. Returns the number of triggers fired.
    pub fn fire(
        &self,
        event: TriggerEvent,
        device_path: &str,
        measurements: &[String],
        batch: &RecordBatch,
    ) -> Result<usize> {
        let dev = PartialPath::parse(device_path)?;
        let candidate_paths: Vec<PartialPath> = measurements
            .iter()
            .map(|m| dev.concat_node(m.clone()))
            .collect();

        let matched: Vec<(TriggerMetadata, Arc<dyn TriggerHandler>)> = {
            let guard = self.triggers.read();
            guard
                .values()
                .filter(|e| {
                    e.meta.event == event
                        && candidate_paths.iter().any(|p| e.pattern.match_full_path(p))
                })
                .map(|e| (e.meta.clone(), Arc::clone(&e.handler)))
                .collect()
        };

        let mut fired = 0usize;
        for (meta, handler) in matched {
            fired += 1;
            let outcome = handler.evaluate(device_path, batch);
            let failed = match &outcome {
                Ok(true) => false,
                Ok(false) | Err(_) => true,
            };
            if failed {
                match meta.failure_strategy {
                    FailureStrategy::Pessimistic => {
                        let detail = match outcome {
                            Err(e) => e.to_string(),
                            Ok(false) => format!("trigger '{}' rejected write", meta.name),
                            Ok(true) => unreachable!(),
                        };
                        return Err(IoTDBError::status(
                            TSStatusCode::ExecuteStatementError,
                            format!("pessimistic trigger '{}' failed: {detail}", meta.name),
                        ));
                    }
                    FailureStrategy::Optimistic => {
                        warn!(
                            "optimistic trigger '{}' failed on {device_path}, continuing write",
                            meta.name
                        );
                    }
                }
            }
        }
        Ok(fired)
    }
}
