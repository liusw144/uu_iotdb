// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/subscription/broker/SubscriptionBroker.java
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/subscription/meta/topic/TopicMeta.java

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use crate::pipe::PipeEvent;

/// Subscription payload format (`TopicConstant.FORMAT_KEY`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TopicFormat {
    /// Tablet / SessionDataSets payload (`SessionDataSetsHandler`).
    TabletDataSet,
    /// TsFile file payload (`TsFileHandler`).
    TsFile,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicMeta {
    pub name: String,
    pub path_pattern: String,
    pub format: TopicFormat,
    pub attributes: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerGroupMeta {
    pub group_id: String,
    pub consumers: BTreeSet<String>,
    pub subscribed_topics: BTreeSet<String>,
    /// `topic_name -> last committed offset`
    pub committed_offsets: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscriptionInfo {
    pub topic_name: String,
    pub consumer_group_id: String,
    pub consumers: Vec<String>,
    pub committed_offset: u64,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct BrokerState {
    topics: BTreeMap<String, TopicMeta>,
    groups: BTreeMap<String, ConsumerGroupMeta>,
    /// `topic_name -> ordered log of published PipeEvents`
    topic_logs: BTreeMap<String, Vec<PipeEvent>>,
}

/// Manages `CREATE/DROP/SHOW TOPICS`, `SHOW SUBSCRIPTIONS`, consumer group offsets,
/// and dual-format (Tablet & TsFile) message delivery with disk persistence.
pub struct SubscriptionBroker {
    snapshot_path: Option<PathBuf>,
    state: RwLock<BrokerState>,
}

impl Default for SubscriptionBroker {
    fn default() -> Self {
        Self::new_in_memory()
    }
}

impl SubscriptionBroker {
    pub fn new_in_memory() -> Self {
        Self {
            snapshot_path: None,
            state: RwLock::new(BrokerState::default()),
        }
    }

    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        let dir = dir.as_ref();
        fs::create_dir_all(dir).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("mkdir sub dir: {e}"),
            )
        })?;
        let snap = dir.join("subscriptions.snapshot");
        let state = if snap.exists() {
            let bytes = fs::read(&snap).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("read sub snap: {e}"),
                )
            })?;
            serde_json::from_slice(&bytes).map_err(|e| {
                IoTDBError::status(TSStatusCode::MetadataError, format!("decode sub snap: {e}"))
            })?
        } else {
            BrokerState::default()
        };
        Ok(Self {
            snapshot_path: Some(snap),
            state: RwLock::new(state),
        })
    }

    fn persist_locked(&self, state: &BrokerState) -> Result<()> {
        let Some(ref snap) = self.snapshot_path else {
            return Ok(());
        };
        let bytes = serde_json::to_vec(state).map_err(|e| {
            IoTDBError::status(TSStatusCode::MetadataError, format!("encode sub snap: {e}"))
        })?;
        // Upstream #19535: crash-safe fsync persistence so failover never loses committed offsets.
        iotdb_common::atomic_write_synced(snap, &bytes)?;
        Ok(())
    }

    /// `CREATE TOPIC <name> WITH (...)`
    pub fn create_topic(&self, meta: TopicMeta) -> Result<()> {
        let mut guard = self.state.write();
        if guard.topics.contains_key(&meta.name) {
            return Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("topic '{}' already exists", meta.name),
            ));
        }
        guard.topic_logs.entry(meta.name.clone()).or_default();
        guard.topics.insert(meta.name.clone(), meta);
        self.persist_locked(&guard)
    }

    /// `DROP TOPIC <name>`
    pub fn drop_topic(&self, name: &str) -> Result<()> {
        let mut guard = self.state.write();
        if !guard.topics.contains_key(name) {
            return Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("topic '{name}' does not exist"),
            ));
        }
        if guard
            .groups
            .values()
            .any(|g| g.subscribed_topics.contains(name))
        {
            return Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("topic '{name}' still has active subscriptions"),
            ));
        }
        guard.topics.remove(name);
        guard.topic_logs.remove(name);
        self.persist_locked(&guard)
    }

    /// `SHOW TOPICS`
    pub fn show_topics(&self) -> Vec<TopicMeta> {
        self.state.read().topics.values().cloned().collect()
    }

    /// Subscribes `consumer_id` in `group_id` to `topic_name`.
    pub fn subscribe(&self, group_id: &str, consumer_id: &str, topic_name: &str) -> Result<()> {
        let mut guard = self.state.write();
        if !guard.topics.contains_key(topic_name) {
            return Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("topic '{topic_name}' does not exist"),
            ));
        }
        let group = guard
            .groups
            .entry(group_id.to_string())
            .or_insert_with(|| ConsumerGroupMeta {
                group_id: group_id.to_string(),
                ..Default::default()
            });
        group.consumers.insert(consumer_id.to_string());
        group.subscribed_topics.insert(topic_name.to_string());
        group
            .committed_offsets
            .entry(topic_name.to_string())
            .or_insert(0);
        self.persist_locked(&guard)
    }

    pub fn unsubscribe(&self, group_id: &str, consumer_id: &str, topic_name: &str) -> Result<()> {
        let mut guard = self.state.write();
        if let Some(group) = guard.groups.get_mut(group_id) {
            group.consumers.remove(consumer_id);
            if group.consumers.is_empty() {
                group.subscribed_topics.remove(topic_name);
            }
        }
        self.persist_locked(&guard)
    }

    /// `SHOW SUBSCRIPTIONS`
    pub fn show_subscriptions(&self) -> Vec<SubscriptionInfo> {
        let guard = self.state.read();
        let mut out = Vec::new();
        for g in guard.groups.values() {
            for topic in &g.subscribed_topics {
                out.push(SubscriptionInfo {
                    topic_name: topic.clone(),
                    consumer_group_id: g.group_id.clone(),
                    consumers: g.consumers.iter().cloned().collect(),
                    committed_offset: *g.committed_offsets.get(topic).unwrap_or(&0),
                });
            }
        }
        out
    }

    /// Publishes an event (Tablet or TsFile) into `topic_name`.
    pub fn publish(&self, topic_name: &str, event: PipeEvent) -> Result<()> {
        let mut guard = self.state.write();
        let topic = guard.topics.get(topic_name).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("topic '{topic_name}' does not exist"),
            )
        })?;
        // Validate payload matches topic format.
        match (topic.format, &event) {
            (TopicFormat::TabletDataSet, PipeEvent::Tablet { .. })
            | (TopicFormat::TsFile, PipeEvent::TsFile { .. })
            | (_, PipeEvent::Heartbeat { .. }) => {}
            (fmt, ev) => {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("topic '{topic_name}' expects {fmt:?} payload, got {ev:?}"),
                ));
            }
        }
        let log = guard.topic_logs.entry(topic_name.to_string()).or_default();
        // Upstream #19535: idempotent replay protection across leader failover (dedup by commit_index).
        let idx = event.commit_index();
        if idx > 0 && log.iter().any(|e| e.commit_index() == idx) {
            return Ok(());
        }
        log.push(event);
        const MAX_TOPIC_LOG_EVENTS: usize = 8_192;
        if log.len() > MAX_TOPIC_LOG_EVENTS {
            let drop_n = log.len() - MAX_TOPIC_LOG_EVENTS;
            log.drain(0..drop_n);
        }
        self.persist_locked(&guard)
    }

    /// Returns the persisted committed offset for `group_id` on `topic_name`.
    pub fn committed_offset(&self, group_id: &str, topic_name: &str) -> Option<u64> {
        self.state
            .read()
            .groups
            .get(group_id)
            .and_then(|g| g.committed_offsets.get(topic_name).copied())
    }

    /// Polls up to `max_messages` uncommitted events for `group_id` on `topic_name`.
    pub fn poll(
        &self,
        group_id: &str,
        topic_name: &str,
        max_messages: usize,
    ) -> Result<Vec<PipeEvent>> {
        let guard = self.state.read();
        let group = guard.groups.get(group_id).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("consumer group '{group_id}' does not exist"),
            )
        })?;
        if !group.subscribed_topics.contains(topic_name) {
            return Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("group '{group_id}' is not subscribed to '{topic_name}'"),
            ));
        }
        let committed = *group.committed_offsets.get(topic_name).unwrap_or(&0);
        let events = guard
            .topic_logs
            .get(topic_name)
            .map(|log| {
                log.iter()
                    .filter(|e| e.commit_index() > committed)
                    .take(max_messages)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        Ok(events)
    }

    /// Returns the highest persisted `commit_index` across all topic logs and consumer group
    /// committed offsets, so a restarted DataNode can assign strictly monotonic indices.
    pub fn max_commit_index(&self) -> u64 {
        let guard = self.state.read();
        let log_max = guard
            .topic_logs
            .values()
            .flat_map(|log| log.iter().map(PipeEvent::commit_index))
            .max()
            .unwrap_or(0);
        let group_max = guard
            .groups
            .values()
            .flat_map(|g| g.committed_offsets.values().copied())
            .max()
            .unwrap_or(0);
        log_max.max(group_max)
    }

    /// Commits consumption progress for `group_id` on `topic_name`.
    pub fn commit(&self, group_id: &str, topic_name: &str, commit_index: u64) -> Result<()> {
        let mut guard = self.state.write();
        let group = guard.groups.get_mut(group_id).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("consumer group '{group_id}' does not exist"),
            )
        })?;
        let cur = group
            .committed_offsets
            .entry(topic_name.to_string())
            .or_insert(0);
        if commit_index > *cur {
            *cur = commit_index;
        }
        // Evict log entries already acknowledged by ALL consumer groups subscribed to `topic_name`.
        let min_acked = guard
            .groups
            .values()
            .filter(|g| g.subscribed_topics.contains(topic_name))
            .map(|g| g.committed_offsets.get(topic_name).copied().unwrap_or(0))
            .min();
        if let Some(floor) = min_acked.filter(|&f| f > 0) {
            if let Some(log) = guard.topic_logs.get_mut(topic_name) {
                log.retain(|e| e.commit_index() > floor);
            }
        }
        self.persist_locked(&guard)
    }
}
