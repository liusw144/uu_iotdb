// End-to-end verification for M1.4:
// Server-side PreparedStatement over BOTH SQL (`PREPARE` / `EXECUTE ... USING` /
// `EXECUTE IMMEDIATE` / `DEALLOCATE PREPARE`) and Thrift Binary/Compact RPCs
// (`prepareStatement` / `executePreparedStatement` / `deallocatePreparedStatement`),
// AST-level SQL-injection immunity, Java `PreparedParameterSerde` binary roundtrip,
// per-session quota enforcement, and automatic cleanup on `closeSession`.

use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_common::TSStatusCode;
use iotdb_datanode::{
    decode_prepared_parameters, encode_prepared_parameters, ClientRpcServer, CompactInputProtocol,
    SqlDialect, TsBlock, MAX_PREPARED_STATEMENTS_PER_SESSION,
};
use iotdb_sql::PreparedLiteral;
use iotdb_thrift::client::{
    TsCloseSessionReq, TsDeallocatePreparedReq, TsExecutePreparedReq, TsExecuteStatementReq,
    TsExecuteStatementResp, TsOpenSessionReq, TsOpenSessionResp, TsPrepareReq, TsPrepareResp,
    TsProtocolVersion,
};
use iotdb_thrift::common::TsStatus;
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::compact::TCompactOutputProtocol;
use iotdb_thrift::pilota::thrift::{
    Message, TInputProtocol, TMessageIdentifier, TMessageType, TOutputProtocol, TStructIdentifier,
    TType,
};
use iotdb_thrift::pilota::AHashMap;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tsfile::reader::TsValue;

fn exec_sql(srv: &ClientRpcServer, sid: i64, sql: &str) -> TsExecuteStatementResp {
    srv.execute_statement_req(TsExecuteStatementReq {
        session_id: sid,
        statement: sql.to_string().into(),
        statement_id: 1,
        ..Default::default()
    })
}

fn decode_blocks(resp: &TsExecuteStatementResp) -> Vec<TsBlock> {
    resp.query_result
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .map(|b| TsBlock::deserialize_from_bytes(b.as_ref()).unwrap())
        .collect()
}

fn first_col_strings(resp: &TsExecuteStatementResp) -> Vec<String> {
    let mut out = Vec::new();
    for blk in decode_blocks(resp) {
        if let Some(col) = blk.columns.first() {
            for v in &col.values {
                if let Some(TsValue::Text(b) | TsValue::String(b)) = v {
                    out.push(String::from_utf8_lossy(b.values()).into_owned());
                }
            }
        }
    }
    out
}

#[derive(Clone, Copy)]
enum Proto {
    Binary,
    Compact,
}

async fn rpc_call<Req: Message, Resp: Message + Default>(
    stream: &mut TcpStream,
    proto: Proto,
    method: &str,
    seq: i32,
    req: &Req,
) -> Resp {
    let mut buf = BytesMut::new();
    match proto {
        Proto::Binary => {
            let mut oprot = TBinaryProtocol::new(&mut buf, true);
            write_call(&mut oprot, method, seq, req);
        }
        Proto::Compact => {
            let mut oprot = TCompactOutputProtocol::new(&mut buf, true);
            write_call(&mut oprot, method, seq, req);
        }
    }
    let payload = buf.freeze();
    let mut framed = BytesMut::with_capacity(4 + payload.len());
    framed.put_u32(payload.len() as u32);
    framed.put_slice(&payload);
    stream.write_all(&framed).await.unwrap();
    stream.flush().await.unwrap();

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await.unwrap();
    let len = u32::from_be_bytes(len_buf) as usize;
    let mut raw = vec![0u8; len];
    stream.read_exact(&mut raw).await.unwrap();
    let mut bytes = Bytes::from(raw);
    match proto {
        Proto::Binary => {
            let mut iprot = TBinaryProtocol::new(&mut bytes, true);
            read_reply(&mut iprot)
        }
        Proto::Compact => {
            let mut iprot = CompactInputProtocol::new(&mut bytes);
            read_reply(&mut iprot)
        }
    }
}

fn write_call<O: TOutputProtocol, T: Message>(oprot: &mut O, method: &str, seq: i32, req: &T) {
    oprot
        .write_message_begin(&TMessageIdentifier {
            name: method.to_string().into(),
            message_type: TMessageType::Call,
            sequence_number: seq,
        })
        .unwrap();
    oprot
        .write_struct_begin(&TStructIdentifier { name: "args" })
        .unwrap();
    oprot.write_field_begin(TType::Struct, 1).unwrap();
    req.encode(oprot).unwrap();
    oprot.write_field_end().unwrap();
    oprot.write_field_stop().unwrap();
    oprot.write_struct_end().unwrap();
    oprot.write_message_end().unwrap();
}

fn read_reply<I: TInputProtocol, T: Message + Default>(iprot: &mut I) -> T {
    let _ = iprot.read_message_begin().unwrap();
    iprot.read_struct_begin().unwrap();
    let mut val = T::default();
    loop {
        let f = iprot.read_field_begin().unwrap();
        if f.field_type == TType::Stop {
            break;
        }
        if f.id == Some(0) {
            val = T::decode(iprot).unwrap();
        } else {
            iprot.skip(f.field_type).unwrap();
        }
        iprot.read_field_end().unwrap();
    }
    iprot.read_struct_end().unwrap();
    iprot.read_message_end().unwrap();
    val
}

#[test]
fn prepared_statement_sql_lifecycle_injection_defense_and_parameter_codec() {
    // 1. Verify binary parameter codec roundtrips all supported types cleanly.
    let sample = vec![
        PreparedLiteral::Null,
        PreparedLiteral::Bool(true),
        PreparedLiteral::Int64(-42),
        PreparedLiteral::Float64(3.25),
        PreparedLiteral::String("d1' OR '1'='1".to_string()),
        PreparedLiteral::Blob(vec![0xDE, 0xAD, 0xBE, 0xEF]),
    ];
    let encoded = encode_prepared_parameters(&sample);
    let decoded = decode_prepared_parameters(&encoded).unwrap();
    assert_eq!(decoded, sample);

    // 2. SQL PREPARE / EXECUTE USING / EXECUTE IMMEDIATE / DEALLOCATE PREPARE
    let dir = TempDir::new().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sid = srv
        .sessions
        .create_authenticated_session("root", "UTC", SqlDialect::Table, None);

    for sql in [
        "CREATE DATABASE prepdb",
        "USE prepdb",
        "CREATE TABLE sensors (time TIMESTAMP TIME, device STRING TAG, temp DOUBLE FIELD)",
        "PREPARE ins_s FROM INSERT INTO sensors (time, device, temp) VALUES (?, ?, ?)",
        "EXECUTE ins_s USING 1000, 'd1', 21.5",
        "EXECUTE ins_s USING 2000, 'd2', 28.0",
        "EXECUTE ins_s USING 3000, 'd1', -10.25",
    ] {
        let r = exec_sql(&srv, sid, sql);
        assert_eq!(r.status.code, 200, "SQL failed on '{sql}': {:?}", r.status);
    }

    // Prepare SELECT with 2 positional `?` placeholders (and one literal `'?'` that must NOT be bound).
    let p = exec_sql(
        &srv,
        sid,
        "PREPARE sel_s FROM SELECT device, temp FROM sensors WHERE device = '?' OR (device = ? AND temp > ?) ORDER BY time",
    );
    assert_eq!(p.status.code, 200, "PREPARE sel_s failed: {:?}", p.status);
    let entry = srv.sessions.get_prepared_statement(sid, "sel_s").unwrap();
    assert_eq!(entry.parameter_count, 2);

    let ok_res = exec_sql(&srv, sid, "EXECUTE sel_s USING 'd1', 0.0");
    assert_eq!(
        ok_res.status.code, 200,
        "EXECUTE sel_s failed: {:?}",
        ok_res.status
    );
    let blks = decode_blocks(&ok_res);
    assert_eq!(blks.len(), 1);
    assert_eq!(blks[0].position_count(), 1);
    assert_eq!(blks[0].columns[1].values[0], Some(TsValue::Double(21.5)));

    // Negative parameter value works too.
    let neg_res = exec_sql(&srv, sid, "EXECUTE sel_s USING 'd1', -20.0");
    assert_eq!(neg_res.status.code, 200);
    assert_eq!(decode_blocks(&neg_res)[0].position_count(), 2);

    // SQL Injection payload via USING literal MUST NOT bypass WHERE predicate!
    let inj_res = exec_sql(&srv, sid, "EXECUTE sel_s USING ''' OR ''1''=''1', -100.0");
    assert_eq!(
        inj_res.status.code, 200,
        "injection query errored: {:?}",
        inj_res.status
    );
    assert!(
        decode_blocks(&inj_res)
            .iter()
            .map(|b| b.position_count())
            .sum::<usize>()
            == 0,
        "SQL injection payload must match 0 rows!"
    );

    // SQL Injection payload via INSERT stores literal string safely without dropping table.
    let inj_ins = exec_sql(
        &srv,
        sid,
        "EXECUTE ins_s USING 4000, 'd1''; DROP TABLE sensors; --', 99.0",
    );
    assert_eq!(
        inj_ins.status.code, 200,
        "escaped literal insert failed: {:?}",
        inj_ins.status
    );
    let cnt = exec_sql(&srv, sid, "SELECT COUNT(*) FROM sensors");
    assert_eq!(cnt.status.code, 200);
    assert_eq!(
        decode_blocks(&cnt)[0].columns[0].values[0],
        Some(TsValue::Int64(4))
    );

    // EXECUTE IMMEDIATE with parameter binding
    let imm = exec_sql(
        &srv,
        sid,
        "EXECUTE IMMEDIATE 'SELECT device FROM sensors WHERE temp >= ? AND temp < ?' USING 25.0, 50.0",
    );
    assert_eq!(
        imm.status.code, 200,
        "EXECUTE IMMEDIATE failed: {:?}",
        imm.status
    );
    assert_eq!(first_col_strings(&imm), vec!["d2".to_string()]);

    // Parameter count mismatch -> IllegalParameter
    let bad_cnt = exec_sql(&srv, sid, "EXECUTE sel_s USING 'd1'");
    assert_eq!(bad_cnt.status.code, TSStatusCode::IllegalParameter.code());

    // DEALLOCATE PREPARE removes statement; subsequent EXECUTE returns SemanticError.
    assert_eq!(
        exec_sql(&srv, sid, "DEALLOCATE PREPARE sel_s").status.code,
        200
    );
    let after_dealloc = exec_sql(&srv, sid, "EXECUTE sel_s USING 'd1', 0.0");
    assert_eq!(
        after_dealloc.status.code,
        TSStatusCode::SemanticError.code()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_statement_thrift_binary_compact_anti_injection_and_session_cleanup() {
    let dir = TempDir::new().unwrap();
    let srv = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(Arc::clone(&srv).serve(listener, rx));

    // Seed table & data once.
    let setup_sid =
        srv.sessions
            .create_authenticated_session("root", "UTC", SqlDialect::Table, None);
    for sql in [
        "CREATE DATABASE rpcprep",
        "CREATE TABLE rpcprep.items (time TIMESTAMP TIME, tag_id STRING TAG, val DOUBLE FIELD)",
        "INSERT INTO rpcprep.items (time, tag_id, val) VALUES (100, 'alpha', 10.0), (200, 'beta', 20.0)",
    ] {
        assert_eq!(exec_sql(&srv, setup_sid, sql).status.code, 200);
    }

    for proto in [Proto::Binary, Proto::Compact] {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let mut cfg = AHashMap::default();
        cfg.insert("sql_dialect".into(), "table".into());
        cfg.insert("db".into(), "rpcprep".into());
        let open: TsOpenSessionResp = rpc_call(
            &mut stream,
            proto,
            "openSession",
            1,
            &TsOpenSessionReq {
                client_protocol: TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
                zone_id: "UTC".into(),
                username: "root".into(),
                password: Some("root".into()),
                configuration: Some(cfg),
            },
        )
        .await;
        assert_eq!(open.status.code, 200);
        let sid = open.session_id.unwrap();

        // 1. prepareStatement returns parameter_count = 2
        let prep: TsPrepareResp = rpc_call(
            &mut stream,
            proto,
            "prepareStatement",
            2,
            &TsPrepareReq {
                session_id: sid,
                sql: "SELECT tag_id, val FROM items WHERE tag_id = ? AND val >= ?".into(),
                statement_name: "q_items".into(),
            },
        )
        .await;
        assert_eq!(prep.status.code, 200, "prepareStatement failed: {prep:?}");
        assert_eq!(prep.parameter_count, Some(2));
        assert_eq!(srv.sessions.prepared_statement_count(sid), 1);

        // 2. executePreparedStatement normal match
        let params_ok = encode_prepared_parameters(&[
            PreparedLiteral::String("alpha".into()),
            PreparedLiteral::Float64(5.0),
        ]);
        let res_ok: TsExecuteStatementResp = rpc_call(
            &mut stream,
            proto,
            "executePreparedStatement",
            3,
            &TsExecutePreparedReq {
                session_id: sid,
                statement_name: "q_items".into(),
                parameters: Bytes::from(params_ok),
                fetch_size: None,
                timeout: None,
                statement_id: 1,
            },
        )
        .await;
        assert_eq!(
            res_ok.status.code, 200,
            "executePreparedStatement failed: {res_ok:?}"
        );
        assert_eq!(first_col_strings(&res_ok), vec!["alpha".to_string()]);

        // 3. executePreparedStatement with malicious SQL injection payload -> 0 rows!
        let params_inj = encode_prepared_parameters(&[
            PreparedLiteral::String("' OR '1'='1".into()),
            PreparedLiteral::Float64(-999.0),
        ]);
        let res_inj: TsExecuteStatementResp = rpc_call(
            &mut stream,
            proto,
            "executePreparedStatement",
            4,
            &TsExecutePreparedReq {
                session_id: sid,
                statement_name: "q_items".into(),
                parameters: Bytes::from(params_inj),
                fetch_size: None,
                timeout: None,
                statement_id: 2,
            },
        )
        .await;
        assert_eq!(res_inj.status.code, 200);
        assert!(first_col_strings(&res_inj).is_empty());

        // 4. Register a second prepared statement, deallocate first, then closeSession cleans up all!
        let prep2: TsPrepareResp = rpc_call(
            &mut stream,
            proto,
            "prepareStatement",
            5,
            &TsPrepareReq {
                session_id: sid,
                sql: "SELECT COUNT(*) FROM items".into(),
                statement_name: "q_cnt".into(),
            },
        )
        .await;
        assert_eq!(prep2.status.code, 200);
        assert_eq!(prep2.parameter_count, Some(0));
        assert_eq!(srv.sessions.prepared_statement_count(sid), 2);

        let dealloc: TsStatus = rpc_call(
            &mut stream,
            proto,
            "deallocatePreparedStatement",
            6,
            &TsDeallocatePreparedReq {
                session_id: sid,
                statement_name: "q_items".into(),
            },
        )
        .await;
        assert_eq!(dealloc.code, 200);
        assert_eq!(srv.sessions.prepared_statement_count(sid), 1);

        let close: TsStatus = rpc_call(
            &mut stream,
            proto,
            "closeSession",
            7,
            &TsCloseSessionReq { session_id: sid },
        )
        .await;
        assert_eq!(close.code, 200);
        assert_eq!(
            srv.sessions.prepared_statement_count(sid),
            0,
            "closeSession must release all prepared statements"
        );
    }

    // 5. Per-session quota enforcement prevents unbounded memory abuse.
    let quota_sid =
        srv.sessions
            .create_authenticated_session("root", "UTC", SqlDialect::Table, None);
    for i in 0..MAX_PREPARED_STATEMENTS_PER_SESSION {
        srv.sessions
            .register_prepared_statement(quota_sid, &format!("s_{i}"), "SELECT 1".to_string(), 0)
            .unwrap();
    }
    let over = srv
        .sessions
        .register_prepared_statement(quota_sid, "s_overflow", "SELECT 1".to_string(), 0)
        .unwrap_err();
    assert_eq!(over.status_code(), TSStatusCode::MppMemoryNotEnough);
    srv.sessions.close_session(quota_sid).unwrap();
    assert_eq!(srv.sessions.prepared_statement_count(quota_sid), 0);

    let _ = tx.send(true);
}
