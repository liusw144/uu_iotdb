// Ported from Apache IoTDB 2.0.12:
// - iotdb-core/ainode/iotdb/ainode/core/rpc/client.py
// - iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/service/thrift/ConfigNodeRPCServiceProcessor.java
//! Thrift `IConfigNodeRPCService` multiplexer for ConfigNode port `10710` (coexisting with
//! JSON `ConfigControlServer` via first-byte frame sniffing) and active `getAIHeartbeat` probe.

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_common::{parse_host_port, TSStatusCode};
use iotdb_consensus::RaftRole;
use iotdb_thrift::ainode::{TaiHeartbeatReq, TaiHeartbeatResp};
use iotdb_thrift::common::{
    TConfigNodeLocation, TEndPoint, TNodeResource, TaiNodeConfiguration, TaiNodeLocation, TsStatus,
};
use iotdb_thrift::confignode::{
    TaiNodeConfigurationResp, TaiNodeRegisterReq, TaiNodeRegisterResp, TaiNodeRemoveReq,
    TaiNodeRestartReq, TaiNodeRestartResp,
};
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::compact::{TCompactInputProtocol, TCompactOutputProtocol};
use iotdb_thrift::pilota::thrift::{
    Message, TInputProtocol, TMessageIdentifier, TMessageType, TOutputProtocol, TStructIdentifier,
    TType,
};
use iotdb_thrift::pilota::{AHashMap, FastStr};

use crate::rpc::ConfigControlServer;
use crate::state_machine::{encode_command, AINodeLocation, ClusterCommand, ConfigNodeInfo};

/// Returns `true` if a 4-byte-length-prefixed frame's first payload byte indicates a Framed
/// Thrift Binary (`0x80`) or Compact (`0x82`) message rather than JSON (`'{'` / `'"'`).
#[inline]
pub fn is_thrift_frame(payload: &[u8]) -> bool {
    matches!(payload.first(), Some(0x80 | 0x82))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ThriftWire {
    Binary,
    Compact,
}

enum DecodedCnCall {
    RegisterAINode(TaiNodeRegisterReq),
    RestartAINode(TaiNodeRestartReq),
    RemoveAINode(TaiNodeRemoveReq),
    GetAINodeConfiguration { node_id: i32 },
    Unknown(String),
}

enum CnReply {
    RegisterAINode(TaiNodeRegisterResp),
    RestartAINode(TaiNodeRestartResp),
    Status(TsStatus),
    GetAINodeConfiguration(TaiNodeConfigurationResp),
    AppException(String),
}

/// Dispatches a single Framed Thrift `IConfigNodeRPCService` payload received on port `10710`.
pub async fn handle_thrift_frame(srv: &ConfigControlServer, payload: Vec<u8>) -> Option<Vec<u8>> {
    let wire = match payload.first() {
        Some(0x80) => ThriftWire::Binary,
        Some(0x82) => ThriftWire::Compact,
        _ => return None,
    };

    let mut raw = Bytes::from(payload);
    let (method, seq, call) = match wire {
        ThriftWire::Binary => {
            let mut iprot = TBinaryProtocol::new(&mut raw, true);
            decode_cn_call(&mut iprot).ok()?
        }
        ThriftWire::Compact => {
            let mut iprot = TCompactInputProtocol::new(&mut raw);
            decode_cn_call(&mut iprot).ok()?
        }
    };

    let reply = match call {
        DecodedCnCall::RegisterAINode(req) => {
            CnReply::RegisterAINode(handle_register_ainode(srv, req).await)
        }
        DecodedCnCall::RestartAINode(req) => {
            CnReply::RestartAINode(handle_restart_ainode(srv, req).await)
        }
        DecodedCnCall::RemoveAINode(req) => CnReply::Status(handle_remove_ainode(srv, req).await),
        DecodedCnCall::GetAINodeConfiguration { node_id } => {
            CnReply::GetAINodeConfiguration(handle_get_ainode_configuration(srv, node_id))
        }
        DecodedCnCall::Unknown(name) => {
            CnReply::AppException(format!("Unknown ConfigNode Thrift method: {name}"))
        }
    };

    encode_cn_reply(wire, &method, seq, &reply).ok()
}

fn ok_ts_status() -> TsStatus {
    TsStatus {
        code: TSStatusCode::SuccessStatus.code(),
        ..Default::default()
    }
}

fn err_ts_status(code: TSStatusCode, msg: String) -> TsStatus {
    TsStatus {
        code: code.code(),
        message: Some(FastStr::from(msg)),
        ..Default::default()
    }
}

fn redirect_ts_status(srv: &ConfigControlServer) -> TsStatus {
    let redirect_node = srv.leader_control_addr_pub().and_then(|addr| {
        let (ip, port) = parse_host_port(&addr).ok()?;
        Some(TEndPoint {
            ip: FastStr::from(ip),
            port: port as i32,
        })
    });
    TsStatus {
        code: TSStatusCode::RedirectionRecommend.code(),
        message: Some(FastStr::from(
            "Current ConfigNode is not Leader; redirect to leader",
        )),
        redirect_node,
        ..Default::default()
    }
}

fn build_thrift_cn_list(cns: &[ConfigNodeInfo]) -> Vec<TConfigNodeLocation> {
    cns.iter()
        .map(|cn| TConfigNodeLocation {
            config_node_id: cn.location.node_id,
            internal_end_point: TEndPoint {
                ip: FastStr::from(cn.location.internal_ip.clone()),
                port: cn.location.internal_port as i32,
            },
            consensus_end_point: TEndPoint {
                ip: FastStr::from(cn.location.internal_ip.clone()),
                port: cn.location.consensus_port as i32,
            },
        })
        .collect()
}

async fn handle_register_ainode(
    srv: &ConfigControlServer,
    req: TaiNodeRegisterReq,
) -> TaiNodeRegisterResp {
    let cn_list = build_thrift_cn_list(&srv.sm.list_config_nodes());
    if srv.raft.role() != RaftRole::Leader {
        return TaiNodeRegisterResp {
            status: redirect_ts_status(srv),
            config_node_list: cn_list,
            ai_node_id: None,
        };
    }

    let cfg = req.ai_node_configuration;
    let loc = AINodeLocation {
        node_id: cfg.location.ai_node_id,
        internal_ip: cfg.location.internal_end_point.ip.to_string(),
        internal_port: cfg.location.internal_end_point.port as u16,
    };
    let cpu_cores = cfg.resource.cpu_core_num.max(1) as u32;
    let max_memory_bytes = cfg.resource.max_memory.max(0) as u64;

    let expected_ip = loc.internal_ip.clone();
    let expected_port = loc.internal_port;
    let requested_id = loc.node_id;
    let cmd = match encode_command(&ClusterCommand::RegisterAINode {
        location: loc,
        cpu_cores,
        max_memory_bytes,
    }) {
        Ok(c) => c,
        Err(e) => {
            return TaiNodeRegisterResp {
                status: err_ts_status(e.status_code(), e.to_string()),
                config_node_list: cn_list,
                ai_node_id: None,
            };
        }
    };

    let raft = Arc::clone(&srv.raft);
    match tokio::task::spawn_blocking(move || raft.propose(cmd)).await {
        Ok(Ok(resp)) => {
            let assigned_id = resp
                .payload
                .as_deref()
                .filter(|b| b.len() == 4)
                .map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
                .or_else(|| {
                    srv.sm
                        .list_ai_nodes()
                        .into_iter()
                        .find(|a| {
                            a.location.internal_ip == expected_ip
                                && a.location.internal_port == expected_port
                        })
                        .map(|a| a.location.node_id)
                })
                .unwrap_or(if requested_id > 0 { requested_id } else { 1 });
            TaiNodeRegisterResp {
                status: ok_ts_status(),
                config_node_list: build_thrift_cn_list(&srv.sm.list_config_nodes()),
                ai_node_id: Some(assigned_id),
            }
        }
        Ok(Err(e)) if e.status_code() == TSStatusCode::RedirectionRecommend => {
            TaiNodeRegisterResp {
                status: redirect_ts_status(srv),
                config_node_list: cn_list,
                ai_node_id: None,
            }
        }
        Ok(Err(e)) => TaiNodeRegisterResp {
            status: err_ts_status(e.status_code(), e.to_string()),
            config_node_list: cn_list,
            ai_node_id: None,
        },
        Err(e) => TaiNodeRegisterResp {
            status: err_ts_status(TSStatusCode::InternalServerError, e.to_string()),
            config_node_list: cn_list,
            ai_node_id: None,
        },
    }
}

async fn handle_restart_ainode(
    srv: &ConfigControlServer,
    req: TaiNodeRestartReq,
) -> TaiNodeRestartResp {
    let cn_list = build_thrift_cn_list(&srv.sm.list_config_nodes());
    if srv.raft.role() != RaftRole::Leader {
        return TaiNodeRestartResp {
            status: redirect_ts_status(srv),
            config_node_list: cn_list,
        };
    }

    let cfg = req.ai_node_configuration;
    let loc = AINodeLocation {
        node_id: cfg.location.ai_node_id,
        internal_ip: cfg.location.internal_end_point.ip.to_string(),
        internal_port: cfg.location.internal_end_point.port as u16,
    };
    let cpu_cores = cfg.resource.cpu_core_num.max(1) as u32;
    let max_memory_bytes = cfg.resource.max_memory.max(0) as u64;

    let cmd = match encode_command(&ClusterCommand::RestartAINode {
        location: loc,
        cpu_cores,
        max_memory_bytes,
    }) {
        Ok(c) => c,
        Err(e) => {
            return TaiNodeRestartResp {
                status: err_ts_status(e.status_code(), e.to_string()),
                config_node_list: cn_list,
            };
        }
    };

    let raft = Arc::clone(&srv.raft);
    match tokio::task::spawn_blocking(move || raft.propose(cmd)).await {
        Ok(Ok(_)) => TaiNodeRestartResp {
            status: ok_ts_status(),
            config_node_list: build_thrift_cn_list(&srv.sm.list_config_nodes()),
        },
        Ok(Err(e)) if e.status_code() == TSStatusCode::RedirectionRecommend => TaiNodeRestartResp {
            status: redirect_ts_status(srv),
            config_node_list: cn_list,
        },
        Ok(Err(e)) => TaiNodeRestartResp {
            status: err_ts_status(e.status_code(), e.to_string()),
            config_node_list: cn_list,
        },
        Err(e) => TaiNodeRestartResp {
            status: err_ts_status(TSStatusCode::InternalServerError, e.to_string()),
            config_node_list: cn_list,
        },
    }
}

async fn handle_remove_ainode(srv: &ConfigControlServer, req: TaiNodeRemoveReq) -> TsStatus {
    if srv.raft.role() != RaftRole::Leader {
        return redirect_ts_status(srv);
    }
    let Some(loc) = req.ai_node_location else {
        return err_ts_status(
            TSStatusCode::RemoveAiNodeError,
            "removeAINode missing aiNodeLocation".to_string(),
        );
    };
    let cmd = match encode_command(&ClusterCommand::RemoveAINode {
        node_id: loc.ai_node_id,
    }) {
        Ok(c) => c,
        Err(e) => return err_ts_status(e.status_code(), e.to_string()),
    };
    let raft = Arc::clone(&srv.raft);
    match tokio::task::spawn_blocking(move || raft.propose(cmd)).await {
        Ok(Ok(_)) => ok_ts_status(),
        Ok(Err(e)) if e.status_code() == TSStatusCode::RedirectionRecommend => {
            redirect_ts_status(srv)
        }
        Ok(Err(e)) => err_ts_status(e.status_code(), e.to_string()),
        Err(e) => err_ts_status(TSStatusCode::InternalServerError, e.to_string()),
    }
}

fn handle_get_ainode_configuration(
    srv: &ConfigControlServer,
    node_id: i32,
) -> TaiNodeConfigurationResp {
    if srv.raft.role() != RaftRole::Leader && srv.leader_control_addr_pub().is_some() {
        return TaiNodeConfigurationResp {
            status: redirect_ts_status(srv),
            ai_node_configuration_map: None,
        };
    }
    let mut map: AHashMap<i32, TaiNodeConfiguration> = AHashMap::default();
    for an in srv.sm.list_ai_nodes() {
        if node_id >= 0 && an.location.node_id != node_id {
            continue;
        }
        map.insert(
            an.location.node_id,
            TaiNodeConfiguration {
                location: TaiNodeLocation {
                    ai_node_id: an.location.node_id,
                    internal_end_point: TEndPoint {
                        ip: FastStr::from(an.location.internal_ip),
                        port: an.location.internal_port as i32,
                    },
                },
                resource: TNodeResource {
                    cpu_core_num: an.cpu_cores as i32,
                    max_memory: an.max_memory_bytes as i64,
                },
            },
        );
    }
    TaiNodeConfigurationResp {
        status: ok_ts_status(),
        ai_node_configuration_map: Some(map),
    }
}

/// Actively probes a registered AINode via Framed Thrift Binary `getAIHeartbeat`.
/// Returns `true` if the AINode responds cleanly within `timeout`.
pub fn probe_ai_heartbeat_sync(host: &str, port: u16, timeout: Duration) -> bool {
    let Ok(addrs) = (host, port).to_socket_addrs() else {
        return false;
    };
    let mut stream_opt = None;
    for sock in addrs {
        if let Ok(s) = TcpStream::connect_timeout(&sock, timeout) {
            stream_opt = Some(s);
            break;
        }
    }
    let Some(mut stream) = stream_opt else {
        return false;
    };
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));

    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    let req = TaiHeartbeatReq {
        heartbeat_timestamp: ts,
        need_sampling_load: false,
        activated: Some(true),
    };

    let mut payload = BytesMut::new();
    {
        let mut oprot = TBinaryProtocol::new(&mut payload, true);
        if oprot
            .write_message_begin(&TMessageIdentifier {
                name: FastStr::from("getAIHeartbeat"),
                message_type: TMessageType::Call,
                sequence_number: 1,
            })
            .is_err()
        {
            return false;
        }
        if oprot
            .write_struct_begin(&TStructIdentifier { name: "args" })
            .is_err()
            || oprot.write_field_begin(TType::Struct, -1).is_err()
            || req.encode(&mut oprot).is_err()
            || oprot.write_field_end().is_err()
            || oprot.write_field_stop().is_err()
            || oprot.write_struct_end().is_err()
            || oprot.write_message_end().is_err()
        {
            return false;
        }
    }

    let mut frame = BytesMut::with_capacity(4 + payload.len());
    frame.put_i32(payload.len() as i32);
    frame.put_slice(&payload);
    if stream.write_all(&frame).is_err() || stream.flush().is_err() {
        return false;
    }

    let mut len_buf = [0u8; 4];
    if stream.read_exact(&mut len_buf).is_err() {
        return false;
    }
    let rlen = i32::from_be_bytes(len_buf);
    if rlen <= 0 || rlen > 1024 * 1024 {
        return false;
    }
    let mut rbody = vec![0u8; rlen as usize];
    if stream.read_exact(&mut rbody).is_err() {
        return false;
    }

    let mut bytes = Bytes::from(rbody);
    let mut iprot = TBinaryProtocol::new(&mut bytes, true);
    let Ok(msg) = iprot.read_message_begin() else {
        return false;
    };
    if msg.message_type != TMessageType::Reply {
        return false;
    }
    if iprot.read_struct_begin().is_err() {
        return false;
    }
    let mut got_ok = false;
    while let Ok(f) = iprot.read_field_begin() {
        if f.field_type == TType::Stop {
            break;
        }
        if f.id == Some(0) {
            if let Ok(resp) = TaiHeartbeatResp::decode(&mut iprot) {
                got_ok = !resp.status.eq_ignore_ascii_case("Unknown");
            }
        } else {
            let _ = iprot.skip(f.field_type);
        }
        let _ = iprot.read_field_end();
    }
    got_ok
}

fn decode_cn_call<I: TInputProtocol>(
    iprot: &mut I,
) -> anyhow::Result<(String, i32, DecodedCnCall)> {
    let msg = iprot.read_message_begin()?;
    let method = msg.name.to_string();
    let seq = msg.sequence_number;
    let call = match method.as_str() {
        "registerAINode" => DecodedCnCall::RegisterAINode(read_struct_arg(iprot)?),
        "restartAINode" => DecodedCnCall::RestartAINode(read_struct_arg(iprot)?),
        "removeAINode" => DecodedCnCall::RemoveAINode(read_struct_arg(iprot)?),
        "getAINodeConfiguration" => DecodedCnCall::GetAINodeConfiguration {
            node_id: read_i32_arg(iprot)?,
        },
        other => {
            skip_args_struct(iprot)?;
            DecodedCnCall::Unknown(other.to_string())
        }
    };
    iprot.read_message_end()?;
    Ok((method, seq, call))
}

fn read_struct_arg<I: TInputProtocol, T: Message + Default>(iprot: &mut I) -> anyhow::Result<T> {
    iprot.read_struct_begin()?;
    let mut val = T::default();
    loop {
        let f = iprot.read_field_begin()?;
        if f.field_type == TType::Stop {
            break;
        }
        if matches!(f.id, Some(-1) | Some(1)) {
            val = T::decode(iprot)?;
        } else {
            iprot.skip(f.field_type)?;
        }
        iprot.read_field_end()?;
    }
    iprot.read_struct_end()?;
    Ok(val)
}

fn read_i32_arg<I: TInputProtocol>(iprot: &mut I) -> anyhow::Result<i32> {
    iprot.read_struct_begin()?;
    let mut val = -1;
    loop {
        let f = iprot.read_field_begin()?;
        if f.field_type == TType::Stop {
            break;
        }
        if matches!(f.id, Some(-1) | Some(1)) {
            val = iprot.read_i32()?;
        } else {
            iprot.skip(f.field_type)?;
        }
        iprot.read_field_end()?;
    }
    iprot.read_struct_end()?;
    Ok(val)
}

fn skip_args_struct<I: TInputProtocol>(iprot: &mut I) -> anyhow::Result<()> {
    iprot.read_struct_begin()?;
    loop {
        let f = iprot.read_field_begin()?;
        if f.field_type == TType::Stop {
            break;
        }
        iprot.skip(f.field_type)?;
        iprot.read_field_end()?;
    }
    iprot.read_struct_end()?;
    Ok(())
}

fn encode_cn_reply(
    wire: ThriftWire,
    method: &str,
    seq: i32,
    reply: &CnReply,
) -> anyhow::Result<Vec<u8>> {
    let mut buf = BytesMut::new();
    match wire {
        ThriftWire::Binary => {
            let mut oprot = TBinaryProtocol::new(&mut buf, true);
            write_reply(&mut oprot, method, seq, reply)?;
        }
        ThriftWire::Compact => {
            let mut oprot = TCompactOutputProtocol::new(&mut buf, true);
            write_reply(&mut oprot, method, seq, reply)?;
        }
    }
    Ok(buf.to_vec())
}

fn write_reply<O: TOutputProtocol>(
    oprot: &mut O,
    method: &str,
    seq: i32,
    reply: &CnReply,
) -> anyhow::Result<()> {
    match reply {
        CnReply::RegisterAINode(r) => write_struct_reply(oprot, method, seq, r),
        CnReply::RestartAINode(r) => write_struct_reply(oprot, method, seq, r),
        CnReply::Status(r) => write_struct_reply(oprot, method, seq, r),
        CnReply::GetAINodeConfiguration(r) => write_struct_reply(oprot, method, seq, r),
        CnReply::AppException(msg) => {
            oprot.write_message_begin(&TMessageIdentifier {
                name: FastStr::from(method.to_string()),
                message_type: TMessageType::Exception,
                sequence_number: seq,
            })?;
            oprot.write_struct_begin(&TStructIdentifier {
                name: "TApplicationException",
            })?;
            oprot.write_field_begin(TType::Binary, 1)?;
            oprot.write_faststr(FastStr::from(msg.clone()))?;
            oprot.write_field_end()?;
            oprot.write_field_begin(TType::I32, 2)?;
            oprot.write_i32(1)?;
            oprot.write_field_end()?;
            oprot.write_field_stop()?;
            oprot.write_struct_end()?;
            oprot.write_message_end()?;
            Ok(())
        }
    }
}

fn write_struct_reply<O: TOutputProtocol, T: Message>(
    oprot: &mut O,
    method: &str,
    seq: i32,
    resp: &T,
) -> anyhow::Result<()> {
    oprot.write_message_begin(&TMessageIdentifier {
        name: FastStr::from(method.to_string()),
        message_type: TMessageType::Reply,
        sequence_number: seq,
    })?;
    oprot.write_struct_begin(&TStructIdentifier { name: "result" })?;
    oprot.write_field_begin(TType::Struct, 0)?;
    resp.encode(oprot)?;
    oprot.write_field_end()?;
    oprot.write_field_stop()?;
    oprot.write_struct_end()?;
    oprot.write_message_end()?;
    Ok(())
}
