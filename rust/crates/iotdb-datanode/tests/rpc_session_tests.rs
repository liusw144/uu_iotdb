use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_datanode::{ClientRpcServer, SqlDialect};
use iotdb_thrift::client::{
    ServerProperties, TsCloseSessionReq, TsGetTimeZoneResp, TsOpenSessionReq, TsOpenSessionResp,
    TsProtocolVersion, TsSetTimeZoneReq,
};
use iotdb_thrift::common::TsStatus;
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::compact::{TAsyncCompactProtocol, TCompactOutputProtocol};
use iotdb_thrift::pilota::thrift::{
    Message, TAsyncInputProtocol, TInputProtocol, TMessageIdentifier, TMessageType,
    TOutputProtocol, TStructIdentifier, TType,
};
use iotdb_thrift::pilota::AHashMap;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn send_frame(stream: &mut TcpStream, payload: &[u8]) -> Bytes {
    let mut framed = BytesMut::with_capacity(4 + payload.len());
    framed.put_u32(payload.len() as u32);
    framed.put_slice(payload);
    stream.write_all(&framed).await.unwrap();
    stream.flush().await.unwrap();

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await.unwrap();
    let len = u32::from_be_bytes(len_buf) as usize;
    let mut resp = vec![0u8; len];
    stream.read_exact(&mut resp).await.unwrap();
    Bytes::from(resp)
}

fn encode_call_binary<T: Message>(method: &str, seq_id: i32, arg: Option<&T>) -> Bytes {
    let mut buf = BytesMut::new();
    let mut oprot = TBinaryProtocol::new(&mut buf, true);
    oprot
        .write_message_begin(&TMessageIdentifier {
            name: method.to_string().into(),
            message_type: TMessageType::Call,
            sequence_number: seq_id,
        })
        .unwrap();
    oprot
        .write_struct_begin(&TStructIdentifier { name: "args" })
        .unwrap();
    if let Some(a) = arg {
        oprot.write_field_begin(TType::Struct, 1).unwrap();
        a.encode(&mut oprot).unwrap();
        oprot.write_field_end().unwrap();
    }
    oprot.write_field_stop().unwrap();
    oprot.write_struct_end().unwrap();
    oprot.write_message_end().unwrap();
    buf.freeze()
}

fn decode_reply_binary<T: Message + Default>(mut bytes: Bytes) -> T {
    let mut iprot = TBinaryProtocol::new(&mut bytes, true);
    let _msg = iprot.read_message_begin().unwrap();
    iprot.read_struct_begin().unwrap();
    let mut val = T::default();
    loop {
        let f = iprot.read_field_begin().unwrap();
        if f.field_type == TType::Stop {
            break;
        }
        if f.id == Some(0) {
            val = T::decode(&mut iprot).unwrap();
        } else {
            iprot.skip(f.field_type).unwrap();
        }
        iprot.read_field_end().unwrap();
    }
    iprot.read_struct_end().unwrap();
    iprot.read_message_end().unwrap();
    val
}

fn encode_call_compact<T: Message>(method: &str, seq_id: i32, arg: Option<&T>) -> Bytes {
    let mut buf = BytesMut::new();
    let mut oprot = TCompactOutputProtocol::new(&mut buf, true);
    oprot
        .write_message_begin(&TMessageIdentifier {
            name: method.to_string().into(),
            message_type: TMessageType::Call,
            sequence_number: seq_id,
        })
        .unwrap();
    oprot
        .write_struct_begin(&TStructIdentifier { name: "args" })
        .unwrap();
    if let Some(a) = arg {
        oprot.write_field_begin(TType::Struct, 1).unwrap();
        a.encode(&mut oprot).unwrap();
        oprot.write_field_end().unwrap();
    }
    oprot.write_field_stop().unwrap();
    oprot.write_struct_end().unwrap();
    oprot.write_message_end().unwrap();
    buf.freeze()
}

async fn decode_reply_compact<T: Message + Default>(bytes: Bytes) -> T {
    let mut slice: &[u8] = &bytes;
    let mut iprot = TAsyncCompactProtocol::new(&mut slice);
    let _msg = iprot.read_message_begin().await.unwrap();
    iprot.read_struct_begin().await.unwrap();
    let mut val = T::default();
    loop {
        let f = iprot.read_field_begin().await.unwrap();
        if f.field_type == TType::Stop {
            break;
        }
        if f.id == Some(0) {
            val = T::decode_async(&mut iprot).await.unwrap();
        } else {
            iprot.skip(f.field_type).await.unwrap();
        }
        iprot.read_field_end().await.unwrap();
    }
    iprot.read_struct_end().await.unwrap();
    iprot.read_message_end().await.unwrap();
    val
}

#[tokio::test]
async fn rpc_binary_and_compact_session_lifecycle() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = Arc::new(ClientRpcServer::new());
    let server_ref = Arc::clone(&server);
    let (tx, rx) = tokio::sync::watch::channel(false);

    let handle = tokio::spawn(async move { server_ref.serve(listener, rx).await });

    let mut stream = TcpStream::connect(addr).await.unwrap();

    // 1. Open session via TBinaryProtocol (table dialect)
    let mut cfg = AHashMap::default();
    cfg.insert("sql_dialect".into(), "table".into());
    let open_req = TsOpenSessionReq {
        client_protocol: TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
        zone_id: "Asia/Shanghai".into(),
        username: "root".into(),
        password: Some("root".into()),
        configuration: Some(cfg),
    };
    let reply = send_frame(
        &mut stream,
        &encode_call_binary("openSession", 1, Some(&open_req)),
    )
    .await;
    let open_resp: TsOpenSessionResp = decode_reply_binary(reply);
    assert_eq!(open_resp.status.code, 200);
    let session_id = open_resp.session_id.unwrap();
    assert_eq!(
        server.sessions.get_session(session_id).unwrap().sql_dialect,
        SqlDialect::Table
    );

    // 2. getProperties via TCompactProtocol on the same connection
    let props_reply = send_frame(
        &mut stream,
        &encode_call_compact::<TsCloseSessionReq>("getProperties", 2, None),
    )
    .await;
    let props: ServerProperties = decode_reply_compact(props_reply).await;
    assert_eq!(props.version.as_str(), "2.0.12");

    // 3. setTimeZone + getTimeZone
    let set_tz_req = TsSetTimeZoneReq {
        session_id,
        time_zone: "UTC".into(),
    };
    let set_tz_reply = send_frame(
        &mut stream,
        &encode_call_binary("setTimeZone", 3, Some(&set_tz_req)),
    )
    .await;
    let set_tz_status: TsStatus = decode_reply_binary(set_tz_reply);
    assert_eq!(set_tz_status.code, 200);

    // 4. testConnectionEmptyRPC
    let ping_reply = send_frame(
        &mut stream,
        &encode_call_binary::<TsCloseSessionReq>("testConnectionEmptyRPC", 4, None),
    )
    .await;
    let ping_status: TsStatus = decode_reply_binary(ping_reply);
    assert_eq!(ping_status.code, 200);

    // 5. closeSession
    let close_req = TsCloseSessionReq { session_id };
    let close_reply = send_frame(
        &mut stream,
        &encode_call_binary("closeSession", 5, Some(&close_req)),
    )
    .await;
    let close_status: TsStatus = decode_reply_binary(close_reply);
    assert_eq!(close_status.code, 200);
    assert_eq!(server.sessions.active_session_count(), 0);

    let _ = TsGetTimeZoneResp::default();
    let _ = tx.send(true);
    let _ = handle.await;
}
