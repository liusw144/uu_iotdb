// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/mqtt/BrokerAuthenticator.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/mqtt/JSONPayloadFormatter.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/mqtt/PublishHandler.java

use std::sync::Arc;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use serde::Deserialize;
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

use crate::rpc::ClientRpcServer;
use crate::tree_write::write_tree_row;

/// Parsed IoTDB MQTT message produced by a [`PayloadFormatter`].
#[derive(Debug, Clone)]
pub struct MqttMessage {
    pub device: String,
    pub timestamp: i64,
    pub measurements: Vec<String>,
    pub values: Vec<Option<TsValue>>,
    pub types: Vec<Option<TSDataType>>,
}

/// Pluggable MQTT payload formatter (`PayloadFormatter.java`).
pub trait PayloadFormatter: Send + Sync {
    fn format(&self, topic: &str, payload: &[u8]) -> Result<Vec<MqttMessage>>;
}

#[derive(Debug, Deserialize)]
struct JsonMqttPayload {
    device: String,
    timestamp: i64,
    measurements: Vec<String>,
    values: Vec<Value>,
}

/// Default IoTDB JSON payload formatter (`JSONPayloadFormatter.java`).
/// Supports both a single JSON object and a JSON array of objects.
pub struct JsonPayloadFormatter;

impl PayloadFormatter for JsonPayloadFormatter {
    fn format(&self, _topic: &str, payload: &[u8]) -> Result<Vec<MqttMessage>> {
        let parsed: Value = serde_json::from_slice(payload).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("invalid MQTT JSON: {e}"),
            )
        })?;
        let items: Vec<JsonMqttPayload> = if parsed.is_array() {
            serde_json::from_value(parsed).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("MQTT array JSON: {e}"),
                )
            })?
        } else {
            vec![serde_json::from_value(parsed).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("MQTT obj JSON: {e}"),
                )
            })?]
        };

        let mut out = Vec::with_capacity(items.len());
        for item in items {
            let mut vals = Vec::with_capacity(item.values.len());
            let mut types = Vec::with_capacity(item.values.len());
            for v in &item.values {
                match v {
                    Value::Null => {
                        vals.push(None);
                        types.push(None);
                    }
                    Value::Bool(b) => {
                        vals.push(Some(TsValue::Boolean(*b)));
                        types.push(Some(TSDataType::Boolean));
                    }
                    Value::Number(n) => {
                        if let Some(i) = n.as_i64() {
                            vals.push(Some(TsValue::Int64(i)));
                            types.push(Some(TSDataType::Int64));
                        } else if let Some(f) = n.as_f64() {
                            vals.push(Some(TsValue::Double(f)));
                            types.push(Some(TSDataType::Double));
                        } else {
                            vals.push(None);
                            types.push(None);
                        }
                    }
                    Value::String(s) => {
                        vals.push(Some(TsValue::Text(Binary::from_str_utf8(s))));
                        types.push(Some(TSDataType::Text));
                    }
                    other => {
                        vals.push(Some(TsValue::Text(Binary::from_str_utf8(
                            &other.to_string(),
                        ))));
                        types.push(Some(TSDataType::Text));
                    }
                }
            }
            out.push(MqttMessage {
                device: item.device,
                timestamp: item.timestamp,
                measurements: item.measurements,
                values: vals,
                types,
            });
        }
        Ok(out)
    }
}

/// Embedded MQTT 3.1.1 Broker service (default port 1883) supporting:
/// - `CONNECT` / `CONNACK` with `Authorizer` username/password authentication
/// - `PUBLISH` (QoS 0 and QoS 1 with `PUBACK`)
/// - `PINGREQ` / `PINGRESP` and `DISCONNECT`
pub struct MqttBrokerServer {
    server: Arc<ClientRpcServer>,
    formatter: Arc<dyn PayloadFormatter>,
    conn_semaphore: Arc<tokio::sync::Semaphore>,
}

impl MqttBrokerServer {
    pub fn new(server: Arc<ClientRpcServer>) -> Self {
        let max_conns = server.max_connections().max(1);
        Self {
            server,
            formatter: Arc::new(JsonPayloadFormatter),
            conn_semaphore: Arc::new(tokio::sync::Semaphore::new(max_conns)),
        }
    }

    pub fn with_formatter(
        server: Arc<ClientRpcServer>,
        formatter: Arc<dyn PayloadFormatter>,
    ) -> Self {
        let max_conns = server.max_connections().max(1);
        Self {
            server,
            formatter,
            conn_semaphore: Arc::new(tokio::sync::Semaphore::new(max_conns)),
        }
    }

    pub fn with_max_connections(server: Arc<ClientRpcServer>, max_connections: usize) -> Self {
        Self {
            server,
            formatter: Arc::new(JsonPayloadFormatter),
            conn_semaphore: Arc::new(tokio::sync::Semaphore::new(max_connections.max(1))),
        }
    }

    pub async fn serve(
        self: Arc<Self>,
        listener: TcpListener,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        self.serve_with_tls(listener, None, shutdown).await
    }

    /// Serves MQTT 3.1.1 over plain TCP or MQTTS/mTLS when `tls` is `Some`.
    pub async fn serve_with_tls(
        self: Arc<Self>,
        listener: TcpListener,
        tls: Option<TlsAcceptor>,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
                accepted = listener.accept() => {
                    let (stream, _) = accepted?;
                    let Ok(permit) = Arc::clone(&self.conn_semaphore).try_acquire_owned() else {
                        drop(stream);
                        continue;
                    };
                    let this = Arc::clone(&self);
                    let tls_acc = tls.clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        match tls_acc {
                            Some(acceptor) => {
                                if let Ok(tls_stream) = acceptor.accept(stream).await {
                                    let _ = this.handle_client(tls_stream).await;
                                }
                            }
                            None => {
                                let _ = this.handle_client(stream).await;
                            }
                        }
                    });
                }
            }
        }
        Ok(())
    }

    async fn handle_client<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        mut stream: S,
    ) -> anyhow::Result<()> {
        let mut authed_user: Option<String> = None;
        let idle_timeout = self.server.idle_timeout();
        loop {
            let mut hdr = [0u8; 1];
            match tokio::time::timeout(idle_timeout, stream.read_exact(&mut hdr)).await {
                Ok(Ok(_)) => {}
                _ => break,
            }
            let packet_type = hdr[0] >> 4;
            let flags = hdr[0] & 0x0F;
            let rem_len = tokio::time::timeout(idle_timeout, read_remaining_length(&mut stream))
                .await
                .map_err(|_| anyhow::anyhow!("MQTT remaining length read timeout"))??;
            let max_allowed = if authed_user.is_none() {
                64 * 1024
            } else {
                16 * 1024 * 1024
            };
            if rem_len > max_allowed {
                anyhow::bail!("MQTT packet size {rem_len} exceeds limit {max_allowed}");
            }
            let _mem_guard = self
                .server
                .memory
                .try_reserve(rem_len as u64)
                .map_err(|e| anyhow::anyhow!("MQTT OOM guard rejected packet: {e}"))?;
            let mut body = vec![0u8; rem_len];
            if rem_len > 0 {
                tokio::time::timeout(idle_timeout, stream.read_exact(&mut body))
                    .await
                    .map_err(|_| anyhow::anyhow!("MQTT body read timeout"))??;
            }

            match packet_type {
                // CONNECT (1)
                1 => {
                    let (user, pass) = parse_connect_credentials(&body)?;
                    let rc = match (user, pass) {
                        (Some(u), Some(p))
                            if self
                                .server
                                .auth
                                .authenticate_async(u.clone(), p.clone())
                                .await
                                .is_ok() =>
                        {
                            authed_user = Some(u);
                            0x00 // Connection Accepted
                        }
                        _ => 0x04, // Bad User Name or Password
                    };
                    // CONNACK: 0x20, 0x02, session_present=0, return_code
                    stream.write_all(&[0x20, 0x02, 0x00, rc]).await?;
                    stream.flush().await?;
                    if rc != 0x00 {
                        break;
                    }
                }
                // PUBLISH (3)
                3 => {
                    let Some(ref user) = authed_user else {
                        break;
                    };
                    let t0 = std::time::Instant::now();
                    let qos = (flags >> 1) & 0x03;
                    let (topic, packet_id, payload) = parse_publish(&body, qos)?;
                    let mut publish_failed = false;
                    match self.formatter.format(&topic, payload) {
                        Ok(msgs) => {
                            for m in msgs {
                                let dev_path = match iotdb_common::PartialPath::parse(&m.device) {
                                    Ok(p) => p,
                                    Err(e) => {
                                        tracing::warn!(
                                            user = user.as_str(),
                                            device = m.device.as_str(),
                                            "MQTT rejected invalid device path: {e}"
                                        );
                                        self.server
                                            .mqtt_errors_total
                                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                        publish_failed = true;
                                        continue;
                                    }
                                };
                                if let Err(e) = self.server.auth.check_tree_privilege(
                                    user,
                                    &dev_path,
                                    crate::auth::TreePrivilege::WriteData,
                                ) {
                                    tracing::warn!(
                                        user = user.as_str(),
                                        device = m.device.as_str(),
                                        "MQTT write denied by RBAC: {e}"
                                    );
                                    self.server.audit.record(
                                        user,
                                        "MQTT_PUBLISH",
                                        &m.device,
                                        e.status_code(),
                                    );
                                    self.server
                                        .mqtt_errors_total
                                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                    publish_failed = true;
                                    continue;
                                }
                                let cluster_rt = self.server.cluster.read().clone();
                                let write_res = if let Some(rt) = cluster_rt {
                                    rt.execute_mqtt_write(&self.server, &m).await
                                } else {
                                    write_tree_row(
                                        &m.device,
                                        m.timestamp,
                                        &m.measurements,
                                        &m.types,
                                        m.values,
                                        false,
                                        &self.server.tree_schema,
                                        &self.server.storage,
                                        &self.server.tree_write_config,
                                    )
                                };
                                if let Err(e) = write_res {
                                    tracing::warn!(
                                        user = user.as_str(),
                                        device = m.device.as_str(),
                                        "MQTT write failed: {e}"
                                    );
                                    self.server
                                        .mqtt_errors_total
                                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                    publish_failed = true;
                                    continue;
                                }
                                self.server.tree_last_cache.invalidate_prefix(&m.device);
                                self.server
                                    .mqtt_messages_total
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            }
                        }
                        Err(e) => {
                            tracing::warn!(
                                user = user.as_str(),
                                topic = topic.as_str(),
                                "MQTT payload parse failed: {e}"
                            );
                            self.server
                                .mqtt_errors_total
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            publish_failed = true;
                        }
                    }
                    self.server.write_latency.observe(t0.elapsed());
                    if publish_failed {
                        // Do NOT send QoS 1 PUBACK on rejected/failed publishes; close connection
                        // so MQTT 3.1.1 clients observe rejection instead of false acknowledgement.
                        if qos == 1 {
                            break;
                        }
                    } else if qos == 1 {
                        if let Some(pid) = packet_id {
                            // PUBACK: 0x40, 0x02, pid_hi, pid_lo
                            let mut ack = [0x40, 0x02, 0, 0];
                            ack[2..4].copy_from_slice(&pid.to_be_bytes());
                            stream.write_all(&ack).await?;
                            stream.flush().await?;
                        }
                    }
                }
                // PINGREQ (12)
                12 => {
                    // PINGRESP: 0xD0, 0x00
                    stream.write_all(&[0xD0, 0x00]).await?;
                    stream.flush().await?;
                }
                // DISCONNECT (14)
                14 => break,
                _ => {}
            }
        }
        Ok(())
    }
}

async fn read_remaining_length<S: AsyncRead + Unpin>(stream: &mut S) -> anyhow::Result<usize> {
    let mut multiplier = 1usize;
    let mut value = 0usize;
    for _ in 0..4 {
        let mut b = [0u8; 1];
        stream.read_exact(&mut b).await?;
        value += ((b[0] & 0x7F) as usize) * multiplier;
        if (b[0] & 0x80) == 0 {
            return Ok(value);
        }
        multiplier *= 128;
    }
    anyhow::bail!("malformed MQTT remaining length")
}

fn read_mqtt_str<'a>(cur: &mut &'a [u8]) -> anyhow::Result<&'a str> {
    if cur.len() < 2 {
        anyhow::bail!("truncated MQTT string length");
    }
    let len = u16::from_be_bytes([cur[0], cur[1]]) as usize;
    *cur = &cur[2..];
    if cur.len() < len {
        anyhow::bail!("truncated MQTT string body");
    }
    let s = std::str::from_utf8(&cur[..len])?;
    *cur = &cur[len..];
    Ok(s)
}

fn parse_connect_credentials(body: &[u8]) -> anyhow::Result<(Option<String>, Option<String>)> {
    let mut cur = body;
    let _proto = read_mqtt_str(&mut cur)?;
    if cur.len() < 4 {
        anyhow::bail!("truncated CONNECT variable header");
    }
    let _level = cur[0];
    let connect_flags = cur[1];
    let _keep_alive = u16::from_be_bytes([cur[2], cur[3]]);
    cur = &cur[4..];

    let _client_id = read_mqtt_str(&mut cur)?;
    let has_will = (connect_flags & 0x04) != 0;
    let has_password = (connect_flags & 0x40) != 0;
    let has_username = (connect_flags & 0x80) != 0;
    if has_will {
        let _will_topic = read_mqtt_str(&mut cur)?;
        let _will_msg = read_mqtt_str(&mut cur)?;
    }
    let username = if has_username {
        Some(read_mqtt_str(&mut cur)?.to_string())
    } else {
        None
    };
    let password = if has_password {
        Some(read_mqtt_str(&mut cur)?.to_string())
    } else {
        None
    };
    Ok((username, password))
}

fn parse_publish(body: &[u8], qos: u8) -> anyhow::Result<(String, Option<u16>, &[u8])> {
    let mut cur = body;
    let topic = read_mqtt_str(&mut cur)?.to_string();
    let packet_id = if qos > 0 {
        if cur.len() < 2 {
            anyhow::bail!("truncated PUBLISH packet id");
        }
        let pid = u16::from_be_bytes([cur[0], cur[1]]);
        cur = &cur[2..];
        Some(pid)
    } else {
        None
    };
    Ok((topic, packet_id, cur))
}
