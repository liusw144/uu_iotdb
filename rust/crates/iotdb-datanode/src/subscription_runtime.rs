// Ported from Apache IoTDB 2.0.12:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/subscription/
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/subscription/receiver/SubscriptionReceiverV1.java
//! Streaming Publish/Subscribe runtime:
//! - SQL lifecycle: `CREATE/DROP/SHOW TOPICS`, `SHOW CREATE TOPIC`, `SHOW SUBSCRIPTIONS`
//! - Reuses M5.1 `PipeEventHub` realtime write stream filtered by `fast_wildcard_match_pattern`
//! - Thrift `pipeSubscribe(TPipeSubscribeReq)` protocol (`Handshake`, `Heartbeat`, `Subscribe`,
//!   `Unsubscribe`, `Poll`, `Commit`/ACK, `Close`) with crash-safe offset persistence.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use iotdb_common::{IoTDBError, PartialPath, Result, TSStatusCode};
use iotdb_plugin_host::{
    fast_wildcard_match_pattern, PipeEvent, SubscriptionBroker, TopicFormat, TopicMeta,
};
use iotdb_thrift::client::{TPipeSubscribeReq, TPipeSubscribeResp, TsExecuteStatementResp};
use iotdb_thrift::common::TsStatus;
use iotdb_thrift::pilota::FastStr;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

use crate::auth::{Authorizer, SystemPrivilege, TreePrivilege};
use crate::pipe_runtime::PipeEventHub;
use crate::rpc::ClientRpcServer;
use crate::tsblock::{TsBlock, TsColumn};

/// `TPipeSubscribeReq.r#type` opcodes matching upstream `PipeSubscribeRequestType.java`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i16)]
pub enum PipeSubscribeRequestType {
    Handshake = 0,
    Heartbeat = 1,
    Subscribe = 2,
    Unsubscribe = 3,
    Poll = 4,
    Commit = 5,
    Close = 6,
}

impl PipeSubscribeRequestType {
    pub fn from_i16(v: i16) -> Result<Self> {
        match v {
            0 => Ok(Self::Handshake),
            1 => Ok(Self::Heartbeat),
            2 => Ok(Self::Subscribe),
            3 => Ok(Self::Unsubscribe),
            4 => Ok(Self::Poll),
            5 => Ok(Self::Commit),
            6 => Ok(Self::Close),
            other => Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("unknown PipeSubscribeRequestType opcode: {other}"),
            )),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubscribeHandshakeBody {
    pub consumer_id: String,
    pub consumer_group_id: String,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubscribeTopicsBody {
    pub consumer_id: String,
    pub consumer_group_id: String,
    pub topic_names: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubscribePollBody {
    pub consumer_id: String,
    pub consumer_group_id: String,
    #[serde(default)]
    pub topic_names: Vec<String>,
    #[serde(default = "default_max_messages")]
    pub max_messages: usize,
}

fn default_max_messages() -> usize {
    64
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubscribeCommitBody {
    pub consumer_id: String,
    pub consumer_group_id: String,
    /// `topic_name -> highest_commit_index_acked`
    pub commits: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubscriptionDeliveryEnvelope {
    pub topic_name: String,
    pub commit_index: u64,
    pub database: String,
    pub device: String,
    pub payload: Vec<u8>,
}

/// DataNode Subscription runtime backed by crash-safe [`SubscriptionBroker`] and [`PipeEventHub`].
pub struct SubscriptionRuntime {
    pub broker: SubscriptionBroker,
    hub: Arc<PipeEventHub>,
    last_ingested_hub_index: AtomicU64,
    next_publish_index: AtomicU64,
    sync_lock: Mutex<()>,
}

impl SubscriptionRuntime {
    pub fn open_with_hub(data_dir: &Path, hub: Arc<PipeEventHub>) -> Result<Self> {
        let sub_dir = data_dir.join("system").join("subscription");
        let broker = SubscriptionBroker::open(&sub_dir)?;
        let topic_cnt = broker.show_topics().len() as u64;
        let max_idx = broker.max_commit_index();
        hub.set_subscription_listener_count(topic_cnt);
        Ok(Self {
            broker,
            hub,
            last_ingested_hub_index: AtomicU64::new(0),
            next_publish_index: AtomicU64::new(max_idx),
            sync_lock: Mutex::new(()),
        })
    }

    fn refresh_listener_count(&self) {
        let topic_cnt = self.broker.show_topics().len() as u64;
        self.hub.set_subscription_listener_count(topic_cnt);
    }

    /// Drains newly captured writes from [`PipeEventHub`] into all matching topics in [`SubscriptionBroker`].
    pub fn sync_from_hub(&self) -> Result<usize> {
        let _guard = self.sync_lock.lock();
        let topics = self.broker.show_topics();
        if topics.is_empty() {
            return Ok(0);
        }
        let after = self.last_ingested_hub_index.load(Ordering::Relaxed);
        let events = self.hub.poll_after(after, 1024, 32 * 1024 * 1024);
        if events.is_empty() {
            return Ok(0);
        }
        let mut max_idx = after;
        let mut published = 0usize;
        for ev in events {
            max_idx = max_idx.max(ev.commit_index);
            for topic in &topics {
                if topic.format != TopicFormat::TabletDataSet {
                    continue;
                }
                if fast_wildcard_match_pattern(&topic.path_pattern, &ev.device_or_table)
                    || fast_wildcard_match_pattern(&topic.path_pattern, &ev.database)
                {
                    let pub_idx = self.next_publish_index.fetch_add(1, Ordering::Relaxed) + 1;
                    self.broker.publish(
                        &topic.name,
                        PipeEvent::Tablet {
                            commit_index: pub_idx,
                            database: ev.database.clone(),
                            device: ev.device_or_table.clone(),
                            payload: ev.encoded_payload.clone(),
                        },
                    )?;
                    published += 1;
                }
            }
        }
        self.last_ingested_hub_index
            .store(max_idx, Ordering::Relaxed);
        Ok(published)
    }
}

/// Handles Thrift `TPipeSubscribeResp pipeSubscribe(TPipeSubscribeReq req)`.
pub fn handle_pipe_subscribe(
    server: &ClientRpcServer,
    req: TPipeSubscribeReq,
    authed_user: &mut Option<String>,
) -> TPipeSubscribeResp {
    let op = match PipeSubscribeRequestType::from_i16(req.r#type) {
        Ok(o) => o,
        Err(e) => return sub_err_resp(req.version, req.r#type, e.status_code(), e.to_string()),
    };
    let body_bytes = req.body.as_deref().unwrap_or(&[]);
    match dispatch_subscribe_op(server, op, body_bytes, authed_user) {
        Ok(frames) => TPipeSubscribeResp {
            status: TsStatus {
                code: TSStatusCode::SuccessStatus.code(),
                ..Default::default()
            },
            version: req.version,
            r#type: req.r#type,
            body: if frames.is_empty() {
                None
            } else {
                Some(frames)
            },
        },
        Err(e) => sub_err_resp(req.version, req.r#type, e.status_code(), e.to_string()),
    }
}

fn dispatch_subscribe_op(
    server: &ClientRpcServer,
    op: PipeSubscribeRequestType,
    body_bytes: &[u8],
    authed_user: &mut Option<String>,
) -> Result<Vec<Bytes>> {
    let rt = &server.subscription_runtime;
    match op {
        PipeSubscribeRequestType::Handshake => {
            let hs: SubscribeHandshakeBody = serde_json::from_slice(body_bytes).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("invalid subscribe handshake payload: {e}"),
                )
            })?;
            let user = if hs.username.is_empty() {
                "root"
            } else {
                hs.username.as_str()
            };
            server.auth.authenticate(user, &hs.password)?;
            *authed_user = Some(user.to_string());
            Ok(Vec::new())
        }
        PipeSubscribeRequestType::Heartbeat => {
            if authed_user.is_none() {
                return Err(IoTDBError::status(
                    TSStatusCode::NotLogin,
                    "pipeSubscribe handshake required before heartbeat",
                ));
            }
            Ok(Vec::new())
        }
        PipeSubscribeRequestType::Close => {
            *authed_user = None;
            Ok(Vec::new())
        }
        PipeSubscribeRequestType::Subscribe => {
            let user = authed_user.as_deref().ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::NotLogin,
                    "pipeSubscribe handshake required before Subscribe",
                )
            })?;
            let sub: SubscribeTopicsBody = serde_json::from_slice(body_bytes).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("invalid subscribe payload: {e}"),
                )
            })?;
            let all_topics = rt.broker.show_topics();
            for topic in &sub.topic_names {
                if let Some(meta) = all_topics.iter().find(|t| &t.name == topic) {
                    check_topic_read_access(&server.auth, user, &meta.path_pattern)?;
                }
                rt.broker
                    .subscribe(&sub.consumer_group_id, &sub.consumer_id, topic)?;
            }
            Ok(Vec::new())
        }
        PipeSubscribeRequestType::Unsubscribe => {
            let _user = authed_user.as_deref().ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::NotLogin,
                    "pipeSubscribe handshake required before Unsubscribe",
                )
            })?;
            let sub: SubscribeTopicsBody = serde_json::from_slice(body_bytes).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("invalid unsubscribe payload: {e}"),
                )
            })?;
            for topic in &sub.topic_names {
                rt.broker
                    .unsubscribe(&sub.consumer_group_id, &sub.consumer_id, topic)?;
            }
            Ok(Vec::new())
        }
        PipeSubscribeRequestType::Poll => {
            let user = authed_user.as_deref().ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::NotLogin,
                    "pipeSubscribe handshake required before Poll",
                )
            })?;
            let poll: SubscribePollBody = serde_json::from_slice(body_bytes).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("invalid poll payload: {e}"),
                )
            })?;
            rt.sync_from_hub()?;
            let all_topics = rt.broker.show_topics();
            let topics_to_poll: Vec<String> = if poll.topic_names.is_empty() {
                rt.broker
                    .show_subscriptions()
                    .into_iter()
                    .filter(|s| s.consumer_group_id == poll.consumer_group_id)
                    .map(|s| s.topic_name)
                    .collect()
            } else {
                poll.topic_names
            };
            let mut frames = Vec::new();
            let mut budget = poll.max_messages.max(1);
            for topic in topics_to_poll {
                if budget == 0 {
                    break;
                }
                if let Some(meta) = all_topics.iter().find(|t| t.name == topic) {
                    check_topic_read_access(&server.auth, user, &meta.path_pattern)?;
                }
                let events = rt.broker.poll(&poll.consumer_group_id, &topic, budget)?;
                for ev in events {
                    if let PipeEvent::Tablet {
                        commit_index,
                        database,
                        device,
                        payload,
                    } = ev
                    {
                        let env = SubscriptionDeliveryEnvelope {
                            topic_name: topic.clone(),
                            commit_index,
                            database,
                            device,
                            payload,
                        };
                        let bytes = serde_json::to_vec(&env).map_err(|e| {
                            IoTDBError::status(TSStatusCode::InternalServerError, e.to_string())
                        })?;
                        frames.push(Bytes::from(bytes));
                        budget = budget.saturating_sub(1);
                    }
                }
            }
            Ok(frames)
        }
        PipeSubscribeRequestType::Commit => {
            let _user = authed_user.as_deref().ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::NotLogin,
                    "pipeSubscribe handshake required before Commit",
                )
            })?;
            let ack: SubscribeCommitBody = serde_json::from_slice(body_bytes).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("invalid commit payload: {e}"),
                )
            })?;
            for (topic, idx) in ack.commits {
                rt.broker.commit(&ack.consumer_group_id, &topic, idx)?;
            }
            Ok(Vec::new())
        }
    }
}

fn check_topic_read_access(auth: &Authorizer, user: &str, path_pattern: &str) -> Result<()> {
    let has_sys = [
        SystemPrivilege::UsePipe,
        SystemPrivilege::System,
        SystemPrivilege::Maintain,
    ]
    .iter()
    .any(|&p| auth.check_system_privilege(user, p).is_ok());
    if has_sys {
        return Ok(());
    }
    let pat = PartialPath::parse(path_pattern)?;
    auth.check_tree_privilege(user, &pat, TreePrivilege::ReadData)
}

fn sub_err_resp(version: i8, req_type: i16, code: TSStatusCode, msg: String) -> TPipeSubscribeResp {
    TPipeSubscribeResp {
        status: TsStatus {
            code: code.code(),
            message: Some(FastStr::from(msg)),
            ..Default::default()
        },
        version,
        r#type: req_type,
        body: None,
    }
}

// ===========================================================================
// Subscription SQL (`CREATE/DROP/SHOW TOPICS`, `SHOW CREATE TOPIC`, `SHOW SUBSCRIPTIONS`)
// ===========================================================================

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubscriptionSqlCommand {
    CreateTopic {
        name: String,
        if_not_exists: bool,
        attributes: BTreeMap<String, String>,
    },
    DropTopic {
        name: String,
        if_exists: bool,
    },
    ShowTopics {
        name: Option<String>,
    },
    ShowCreateTopic {
        name: String,
    },
    ShowSubscriptions {
        topic: Option<String>,
    },
}

pub fn parse_subscription_sql(raw_sql: &str) -> Result<Option<SubscriptionSqlCommand>> {
    let trimmed = raw_sql
        .trim_start_matches('\u{feff}')
        .trim()
        .trim_end_matches(';')
        .trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let words: Vec<&str> = trimmed.split_whitespace().collect();
    if words.len() < 2 {
        return Ok(None);
    }
    let w0 = words[0].to_ascii_uppercase();
    let w1 = words[1].to_ascii_uppercase();

    if w0 == "SHOW" && (w1 == "TOPICS" || w1 == "TOPIC") {
        return Ok(Some(SubscriptionSqlCommand::ShowTopics {
            name: words.get(2).map(|s| unquote_ident(s)),
        }));
    }
    if w0 == "SHOW"
        && w1 == "CREATE"
        && words
            .get(2)
            .is_some_and(|w| w.eq_ignore_ascii_case("TOPIC"))
    {
        let Some(name) = words.get(3) else {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                "expected `SHOW CREATE TOPIC <topic_name>`",
            ));
        };
        return Ok(Some(SubscriptionSqlCommand::ShowCreateTopic {
            name: unquote_ident(name),
        }));
    }
    if w0 == "SHOW" && w1 == "SUBSCRIPTIONS" {
        let topic = if words.len() >= 4 && words[2].eq_ignore_ascii_case("ON") {
            Some(unquote_ident(words[3]))
        } else {
            None
        };
        return Ok(Some(SubscriptionSqlCommand::ShowSubscriptions { topic }));
    }
    if w0 == "DROP" && w1 == "TOPIC" {
        if words.len() >= 5
            && words[2].eq_ignore_ascii_case("IF")
            && words[3].eq_ignore_ascii_case("EXISTS")
        {
            return Ok(Some(SubscriptionSqlCommand::DropTopic {
                name: unquote_ident(words[4]),
                if_exists: true,
            }));
        }
        let Some(name) = words.get(2) else {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                "expected `DROP TOPIC [IF EXISTS] <topic_name>`",
            ));
        };
        return Ok(Some(SubscriptionSqlCommand::DropTopic {
            name: unquote_ident(name),
            if_exists: false,
        }));
    }
    if w0 == "CREATE" && w1 == "TOPIC" {
        let after_create = trimmed[6..].trim_start();
        let mut rest = after_create[5..].trim_start();
        let mut if_not_exists = false;
        let up = rest.to_ascii_uppercase();
        if up.starts_with("IF ") {
            let parts: Vec<&str> = rest.splitn(4, char::is_whitespace).collect();
            if parts.len() >= 4
                && parts[0].eq_ignore_ascii_case("IF")
                && parts[1].eq_ignore_ascii_case("NOT")
                && parts[2].eq_ignore_ascii_case("EXISTS")
            {
                if_not_exists = true;
                rest = parts[3].trim_start();
            }
        }
        let name_end = rest
            .find(|c: char| c.is_whitespace() || c == '(')
            .unwrap_or(rest.len());
        let name = unquote_ident(&rest[..name_end]);
        if name.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                "missing topic name in CREATE TOPIC",
            ));
        }
        let mut cursor = rest[name_end..].trim_start();
        let mut attributes = BTreeMap::new();
        if cursor.to_ascii_uppercase().starts_with("WITH") {
            cursor = cursor[4..].trim_start();
        }
        if cursor.starts_with('(') {
            if !cursor.ends_with(')') {
                return Err(IoTDBError::status(
                    TSStatusCode::SqlParseError,
                    "unclosed '(' in CREATE TOPIC",
                ));
            }
            let inner = &cursor[1..cursor.len() - 1];
            for item in split_commas(inner) {
                let t = item.trim();
                if t.is_empty() {
                    continue;
                }
                let Some((k, v)) = t.split_once('=') else {
                    return Err(IoTDBError::status(
                        TSStatusCode::SqlParseError,
                        format!("expected `'key'='value'` in CREATE TOPIC, got '{t}'"),
                    ));
                };
                attributes.insert(unquote_ident(k).to_ascii_lowercase(), unquote_ident(v));
            }
        }
        return Ok(Some(SubscriptionSqlCommand::CreateTopic {
            name,
            if_not_exists,
            attributes,
        }));
    }
    Ok(None)
}

fn split_commas(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let bytes = s.as_bytes();
    let mut quote: Option<u8> = None;
    let mut start = 0usize;
    for (i, &b) in bytes.iter().enumerate() {
        if let Some(q) = quote {
            if b == q {
                quote = None;
            }
            continue;
        }
        if matches!(b, b'\'' | b'"' | b'`') {
            quote = Some(b);
            continue;
        }
        if b == b',' {
            out.push(s[start..i].to_string());
            start = i + 1;
        }
    }
    if start <= s.len() {
        out.push(s[start..].to_string());
    }
    out
}

fn unquote_ident(s: &str) -> String {
    let t = s.trim();
    if t.len() >= 2
        && ((t.starts_with('\'') && t.ends_with('\''))
            || (t.starts_with('"') && t.ends_with('"'))
            || (t.starts_with('`') && t.ends_with('`')))
    {
        t[1..t.len() - 1].to_string()
    } else {
        t.to_string()
    }
}

fn check_sub_privilege(
    auth: &Authorizer,
    audit: &crate::guard::AuditLogger,
    user: &str,
    cmd: &SubscriptionSqlCommand,
    raw_sql: &str,
) -> Result<()> {
    let allowed: &[SystemPrivilege] = match cmd {
        SubscriptionSqlCommand::ShowTopics { .. }
        | SubscriptionSqlCommand::ShowCreateTopic { .. }
        | SubscriptionSqlCommand::ShowSubscriptions { .. } => &[
            SystemPrivilege::System,
            SystemPrivilege::Maintain,
            SystemPrivilege::Audit,
        ],
        SubscriptionSqlCommand::CreateTopic { .. } | SubscriptionSqlCommand::DropTopic { .. } => {
            &[SystemPrivilege::System, SystemPrivilege::Maintain]
        }
    };
    if allowed
        .iter()
        .any(|&p| auth.check_system_privilege(user, p).is_ok())
    {
        Ok(())
    } else {
        audit.record(
            user,
            "SUBSCRIPTION_SQL",
            raw_sql,
            TSStatusCode::NoPermission,
        );
        Err(IoTDBError::status(
            TSStatusCode::NoPermission,
            format!("user '{user}' lacks system privilege for Subscription SQL"),
        ))
    }
}

/// Executes Subscription management SQL across Tree & Table dialects (Thrift + REST).
pub fn try_execute_subscription_sql(
    server: &ClientRpcServer,
    raw_sql: &str,
    username: &str,
    is_table: bool,
) -> Option<TsExecuteStatementResp> {
    let cmd = match parse_subscription_sql(raw_sql) {
        Ok(Some(c)) => c,
        Ok(None) => return None,
        Err(e) => return Some(sql_err_resp(e.status_code(), e.to_string())),
    };
    if let Err(e) = check_sub_privilege(&server.auth, &server.audit, username, &cmd, raw_sql) {
        return Some(sql_err_resp(e.status_code(), e.to_string()));
    }
    let is_mut = matches!(
        cmd,
        SubscriptionSqlCommand::CreateTopic { .. } | SubscriptionSqlCommand::DropTopic { .. }
    );
    let res = execute_sub_cmd(server, cmd, is_table);
    if is_mut {
        let code = match &res {
            Ok(r) => {
                TSStatusCode::from_code(r.status.code).unwrap_or(TSStatusCode::InternalServerError)
            }
            Err(e) => e.status_code(),
        };
        server
            .audit
            .record(username, "SUBSCRIPTION_SQL", raw_sql, code);
    }
    Some(match res {
        Ok(r) => r,
        Err(e) => sql_err_resp(e.status_code(), e.to_string()),
    })
}

fn execute_sub_cmd(
    server: &ClientRpcServer,
    cmd: SubscriptionSqlCommand,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    let rt = &server.subscription_runtime;
    match cmd {
        SubscriptionSqlCommand::CreateTopic {
            name,
            if_not_exists,
            attributes,
        } => {
            if rt.broker.show_topics().iter().any(|t| t.name == name) {
                if if_not_exists {
                    return Ok(ok_empty(is_table));
                }
                return Err(IoTDBError::status(
                    TSStatusCode::CreateTopicError,
                    format!("topic '{name}' already exists"),
                ));
            }
            let path_pattern = attributes
                .get("path")
                .or_else(|| attributes.get("pattern"))
                .cloned()
                .unwrap_or_else(|| "root.**".to_string());
            let format = match attributes.get("format").map(|s| s.to_ascii_lowercase()) {
                Some(ref f) if f.contains("tsfile") => TopicFormat::TsFile,
                _ => TopicFormat::TabletDataSet,
            };
            rt.broker.create_topic(TopicMeta {
                name,
                path_pattern,
                format,
                attributes,
            })?;
            rt.refresh_listener_count();
            Ok(ok_empty(is_table))
        }
        SubscriptionSqlCommand::DropTopic { name, if_exists } => {
            if !rt.broker.show_topics().iter().any(|t| t.name == name) {
                if if_exists {
                    return Ok(ok_empty(is_table));
                }
                return Err(IoTDBError::status(
                    TSStatusCode::DropTopicError,
                    format!("topic '{name}' does not exist"),
                ));
            }
            rt.broker.drop_topic(&name)?;
            rt.refresh_listener_count();
            Ok(ok_empty(is_table))
        }
        SubscriptionSqlCommand::ShowTopics { name } => {
            let mut topics = rt.broker.show_topics();
            if let Some(ref f) = name {
                topics.retain(|t| t.name.eq_ignore_ascii_case(f));
            }
            let mut names = Vec::with_capacity(topics.len());
            let mut cfgs = Vec::with_capacity(topics.len());
            for t in topics {
                names.push(Some(text_val(&t.name)));
                cfgs.push(Some(text_val(&format_attrs(
                    &t.attributes,
                    &t.path_pattern,
                ))));
            }
            build_dataset(
                vec![
                    ("TopicName", TSDataType::Text, names),
                    ("TopicConfigs", TSDataType::Text, cfgs),
                ],
                is_table,
            )
        }
        SubscriptionSqlCommand::ShowCreateTopic { name } => {
            let Some(t) = rt
                .broker
                .show_topics()
                .into_iter()
                .find(|t| t.name.eq_ignore_ascii_case(&name))
            else {
                return Err(IoTDBError::status(
                    TSStatusCode::DropTopicError,
                    format!("topic '{name}' does not exist"),
                ));
            };
            let ddl = format!(
                "CREATE TOPIC {} WITH ({})",
                t.name,
                format_attrs(&t.attributes, &t.path_pattern)
            );
            build_dataset(
                vec![
                    ("TopicName", TSDataType::Text, vec![Some(text_val(&t.name))]),
                    ("CreateTopic", TSDataType::Text, vec![Some(text_val(&ddl))]),
                ],
                is_table,
            )
        }
        SubscriptionSqlCommand::ShowSubscriptions { topic } => {
            let mut subs = rt.broker.show_subscriptions();
            if let Some(ref f) = topic {
                subs.retain(|s| s.topic_name.eq_ignore_ascii_case(f));
            }
            let mut tnames = Vec::with_capacity(subs.len());
            let mut groups = Vec::with_capacity(subs.len());
            let mut consumers = Vec::with_capacity(subs.len());
            for s in subs {
                tnames.push(Some(text_val(&s.topic_name)));
                groups.push(Some(text_val(&s.consumer_group_id)));
                consumers.push(Some(text_val(&format!("[{}]", s.consumers.join(", ")))));
            }
            build_dataset(
                vec![
                    ("TopicName", TSDataType::Text, tnames),
                    ("ConsumerGroupName", TSDataType::Text, groups),
                    ("SubscribedConsumers", TSDataType::Text, consumers),
                ],
                is_table,
            )
        }
    }
}

fn format_attrs(attrs: &BTreeMap<String, String>, default_path: &str) -> String {
    if attrs.is_empty() {
        return format!("'path'='{default_path}'");
    }
    attrs
        .iter()
        .map(|(k, v)| format!("'{k}'='{v}'"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn text_val(s: &str) -> TsValue {
    TsValue::Text(Binary::from_str_utf8(s))
}

fn ok_empty(is_table: bool) -> TsExecuteStatementResp {
    TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        table_model: Some(is_table),
        ..Default::default()
    }
}

fn sql_err_resp(code: TSStatusCode, msg: String) -> TsExecuteStatementResp {
    TsExecuteStatementResp {
        status: TsStatus {
            code: code.code(),
            message: Some(FastStr::from(msg)),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn build_dataset(
    cols: Vec<(&'static str, TSDataType, Vec<Option<TsValue>>)>,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    let n_rows = cols.first().map(|c| c.2.len()).unwrap_or(0);
    let col_names: Vec<FastStr> = cols.iter().map(|(n, _, _)| FastStr::from(*n)).collect();
    let type_names: Vec<FastStr> = cols
        .iter()
        .map(|(_, dt, _)| FastStr::from(dt.as_java_name()))
        .collect();
    let ts_cols: Vec<TsColumn> = cols
        .into_iter()
        .map(|(_, dt, vals)| TsColumn::new(dt, vals))
        .collect();
    let frame = if n_rows > 0 {
        let blk = TsBlock::new(vec![0; n_rows], ts_cols)?;
        vec![Bytes::from(blk.serialize_to_bytes()?)]
    } else {
        Vec::new()
    };
    Ok(TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        query_id: Some(1),
        columns: Some(col_names),
        data_type_list: Some(type_names),
        ignore_time_stamp: Some(true),
        query_result: Some(frame),
        more_data: Some(false),
        table_model: Some(is_table),
        ..Default::default()
    })
}
