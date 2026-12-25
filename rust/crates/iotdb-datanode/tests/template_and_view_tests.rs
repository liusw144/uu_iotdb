// End-to-end verification for M3.4:
// 1. Tree Schema Template SQL (CREATE/SHOW/SET/UNSET/ALTER/DROP/DEACTIVATE/CREATE TIMESERIES USING)
//    + automatic template activation on write + persistence across DataNode restart
// 2. Native Thrift Binary RPCs for Schema Template (`createSchemaTemplate`, `setSchemaTemplate`,
//    `querySchemaTemplate`, `createTimeseriesUsingSchemaTemplate`, `unsetSchemaTemplate`, `dropSchemaTemplate`)
// 3. Tree Logical View (`CREATE/ALTER/SHOW/DROP VIEW`) + transparent query expansion + restart persistence
// 4. Table View (`CREATE [OR REPLACE] VIEW`, backtick special characters, nested views,
//    `SHOW VIEWS`, `SHOW CREATE VIEW`, `DROP VIEW`) + transparent expansion + restart persistence

use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_common::TSStatusCode;
use iotdb_datanode::{ClientRpcServer, TsBlock};
use iotdb_schema::{encode_client_serialized_template, MeasurementSpec};
use iotdb_thrift::client::{
    TCreateTimeseriesUsingSchemaTemplateReq, TsCreateSchemaTemplateReq, TsDropSchemaTemplateReq,
    TsExecuteStatementReq, TsExecuteStatementResp, TsOpenSessionReq, TsOpenSessionResp,
    TsProtocolVersion, TsQueryTemplateReq, TsQueryTemplateResp, TsSetSchemaTemplateReq,
    TsUnsetSchemaTemplateReq,
};
use iotdb_thrift::common::TsStatus;
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::{
    Message, TInputProtocol, TMessageIdentifier, TMessageType, TOutputProtocol, TStructIdentifier,
    TType,
};
use iotdb_thrift::pilota::AHashMap;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::reader::TsValue;

fn open_session(srv: &ClientRpcServer, dialect: &str) -> i64 {
    let mut cfg = AHashMap::default();
    cfg.insert("sql_dialect".into(), dialect.to_string().into());
    let resp = srv.open_session_req(TsOpenSessionReq {
        client_protocol: TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
        zone_id: "UTC".into(),
        username: "root".into(),
        password: Some("root".into()),
        configuration: Some(cfg),
    });
    assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());
    resp.session_id.unwrap()
}

fn must_ok(srv: &ClientRpcServer, sid: i64, sql: &str) -> TsExecuteStatementResp {
    let resp = srv.execute_statement_req(TsExecuteStatementReq {
        session_id: sid,
        statement: sql.to_string().into(),
        statement_id: 1,
        ..Default::default()
    });
    assert_eq!(
        resp.status.code,
        TSStatusCode::SuccessStatus.code(),
        "SQL failed: {sql}\nstatus: {:?}",
        resp.status
    );
    resp
}

fn decode_rows(resp: &TsExecuteStatementResp) -> Vec<Vec<Option<TsValue>>> {
    let mut rows = Vec::new();
    for raw in resp.query_result.as_deref().unwrap_or(&[]) {
        let blk = TsBlock::deserialize_from_bytes(raw.as_ref()).unwrap();
        let n = blk.times.len();
        for r in 0..n {
            let mut row = Vec::with_capacity(blk.columns.len());
            for c in &blk.columns {
                row.push(c.values[r].clone());
            }
            rows.push(row);
        }
    }
    rows
}

fn as_str(v: &Option<TsValue>) -> String {
    match v {
        Some(TsValue::String(b) | TsValue::Text(b)) => {
            String::from_utf8_lossy(b.values()).into_owned()
        }
        other => panic!("expected string, got {other:?}"),
    }
}

fn as_f64(v: &Option<TsValue>) -> f64 {
    match v {
        Some(TsValue::Double(x)) => *x,
        Some(TsValue::Float(x)) => *x as f64,
        Some(TsValue::Int64(x)) => *x as f64,
        Some(TsValue::Int32(x)) => *x as f64,
        other => panic!("expected numeric, got {other:?}"),
    }
}

fn as_i64(v: &Option<TsValue>) -> i64 {
    match v {
        Some(TsValue::Int64(x) | TsValue::Timestamp(x)) => *x,
        Some(TsValue::Int32(x)) => *x as i64,
        other => panic!("expected i64, got {other:?}"),
    }
}

async fn rpc_call_binary<Req: Message, Resp: Message + Default>(
    stream: &mut TcpStream,
    method: &str,
    seq: i32,
    req: &Req,
) -> Resp {
    let mut buf = BytesMut::new();
    let mut oprot = TBinaryProtocol::new(&mut buf, true);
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
    req.encode(&mut oprot).unwrap();
    oprot.write_field_end().unwrap();
    oprot.write_field_stop().unwrap();
    oprot.write_struct_end().unwrap();
    oprot.write_message_end().unwrap();

    let mut frame = BytesMut::with_capacity(4 + buf.len());
    frame.put_i32(buf.len() as i32);
    frame.put_slice(&buf);
    stream.write_all(&frame).await.unwrap();

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await.unwrap();
    let frame_len = i32::from_be_bytes(len_buf) as usize;
    let mut reply = vec![0u8; frame_len];
    stream.read_exact(&mut reply).await.unwrap();

    let mut bytes = Bytes::from(reply);
    let mut iprot = TBinaryProtocol::new(&mut bytes, true);
    let msg = iprot.read_message_begin().unwrap();
    assert_eq!(msg.message_type, TMessageType::Reply);
    iprot.read_struct_begin().unwrap();
    let mut result = Resp::default();
    loop {
        let f = iprot.read_field_begin().unwrap();
        if f.field_type == TType::Stop {
            break;
        }
        if f.id == Some(0) {
            result = Resp::decode(&mut iprot).unwrap();
        } else {
            iprot.skip(f.field_type).unwrap();
        }
        iprot.read_field_end().unwrap();
    }
    iprot.read_struct_end().unwrap();
    iprot.read_message_end().unwrap();
    result
}

#[test]
fn tree_schema_template_sql_auto_activate_and_restart_persistence() {
    let dir = TempDir::new().unwrap();
    {
        let srv = ClientRpcServer::open(dir.path()).unwrap();
        let sid = open_session(&srv, "tree");

        must_ok(&srv, sid, "CREATE DATABASE root.factory");
        must_ok(
            &srv,
            sid,
            "CREATE SCHEMA TEMPLATE t_env (temperature FLOAT encoding=GORILLA compression=SNAPPY, status BOOLEAN)",
        );

        let tpls = decode_rows(&must_ok(&srv, sid, "SHOW SCHEMA TEMPLATES"));
        assert_eq!(tpls.len(), 1);
        assert_eq!(as_str(&tpls[0][0]), "t_env");

        let nodes = decode_rows(&must_ok(&srv, sid, "SHOW NODES IN SCHEMA TEMPLATE t_env"));
        assert_eq!(nodes.len(), 2);

        must_ok(&srv, sid, "SET SCHEMA TEMPLATE t_env TO root.factory");
        let set_paths = decode_rows(&must_ok(&srv, sid, "SHOW PATHS SET SCHEMA TEMPLATE t_env"));
        assert_eq!(set_paths.len(), 1);
        assert_eq!(as_str(&set_paths[0][0]), "root.factory");

        // Writing to a device under `root.factory` must automatically activate the template!
        must_ok(
            &srv,
            sid,
            "INSERT INTO root.factory.d1(timestamp, temperature) VALUES (1000, 26.5)",
        );
        let using_paths = decode_rows(&must_ok(
            &srv,
            sid,
            "SHOW PATHS USING SCHEMA TEMPLATE t_env",
        ));
        assert_eq!(using_paths.len(), 1);
        assert_eq!(as_str(&using_paths[0][0]), "root.factory.d1");

        // Both template measurements (temperature & status) must now exist on root.factory.d1.
        let ts_rows = decode_rows(&must_ok(&srv, sid, "SHOW TIMESERIES root.factory.d1.**"));
        let ts_names: Vec<String> = ts_rows.iter().map(|r| as_str(&r[0])).collect();
        assert!(ts_names.contains(&"root.factory.d1.temperature".to_string()));
        assert!(ts_names.contains(&"root.factory.d1.status".to_string()));

        // ALTER TEMPLATE ADD propagates the new measurement to activated devices.
        must_ok(
            &srv,
            sid,
            "ALTER SCHEMA TEMPLATE t_env ADD (humidity DOUBLE)",
        );
        let ts_after = decode_rows(&must_ok(&srv, sid, "SHOW TIMESERIES root.factory.d1.**"));
        let ts_after_names: Vec<String> = ts_after.iter().map(|r| as_str(&r[0])).collect();
        assert!(ts_after_names.contains(&"root.factory.d1.humidity".to_string()));

        // Explicit activation on d2.
        must_ok(
            &srv,
            sid,
            "CREATE TIMESERIES USING SCHEMA TEMPLATE ON root.factory.d2",
        );
        must_ok(&srv, sid, "FLUSH");
    }

    // Restart DataNode from the same directory and verify persistence + teardown lifecycle.
    let srv2 = ClientRpcServer::open(dir.path()).unwrap();
    let sid2 = open_session(&srv2, "tree");
    let tpls2 = decode_rows(&must_ok(&srv2, sid2, "SHOW SCHEMA TEMPLATES"));
    assert_eq!(tpls2.len(), 1);
    assert_eq!(as_str(&tpls2[0][0]), "t_env");

    let using2: Vec<String> = decode_rows(&must_ok(
        &srv2,
        sid2,
        "SHOW PATHS USING SCHEMA TEMPLATE t_env",
    ))
    .iter()
    .map(|r| as_str(&r[0]))
    .collect();
    assert_eq!(using2, vec!["root.factory.d1", "root.factory.d2"]);

    must_ok(
        &srv2,
        sid2,
        "DEACTIVATE SCHEMA TEMPLATE t_env FROM root.factory.**",
    );
    must_ok(&srv2, sid2, "UNSET SCHEMA TEMPLATE t_env FROM root.factory");
    must_ok(&srv2, sid2, "DROP SCHEMA TEMPLATE t_env");
    assert!(decode_rows(&must_ok(&srv2, sid2, "SHOW SCHEMA TEMPLATES")).is_empty());
}

#[tokio::test]
async fn thrift_schema_template_rpcs_over_tcp_binary() {
    let dir = TempDir::new().unwrap();
    let srv = Arc::new(ClientRpcServer::open(dir.path()).unwrap());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let srv_bg = Arc::clone(&srv);
    let handle = tokio::spawn(async move {
        let _ = srv_bg.serve(listener, shutdown_rx).await;
    });

    let mut stream = TcpStream::connect(addr).await.unwrap();
    let open_resp: TsOpenSessionResp = rpc_call_binary(
        &mut stream,
        "openSession",
        1,
        &TsOpenSessionReq {
            client_protocol: TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
            zone_id: "UTC".into(),
            username: "root".into(),
            password: Some("root".into()),
            configuration: None,
        },
    )
    .await;
    assert_eq!(open_resp.status.code, TSStatusCode::SuccessStatus.code());
    let sid = open_resp.session_id.unwrap();

    // Create DB via SQL then createSchemaTemplate via native Thrift binary wire format.
    let db_resp: TsExecuteStatementResp = rpc_call_binary(
        &mut stream,
        "executeStatementV2",
        2,
        &TsExecuteStatementReq {
            session_id: sid,
            statement: "CREATE DATABASE root.rpc_tpl".into(),
            statement_id: 1,
            ..Default::default()
        },
    )
    .await;
    assert_eq!(db_resp.status.code, TSStatusCode::SuccessStatus.code());

    let wire = encode_client_serialized_template(
        "t_rpc",
        true,
        &[
            MeasurementSpec::new(
                "s1",
                TSDataType::Double,
                TSEncoding::Gorilla,
                CompressionType::Snappy,
            ),
            MeasurementSpec::new(
                "s2",
                TSDataType::Int32,
                TSEncoding::Ts2Diff,
                CompressionType::Snappy,
            ),
        ],
    );
    let create_st: TsStatus = rpc_call_binary(
        &mut stream,
        "createSchemaTemplate",
        3,
        &TsCreateSchemaTemplateReq {
            session_id: sid,
            name: "t_rpc".into(),
            serialized_template: Bytes::from(wire),
        },
    )
    .await;
    assert_eq!(create_st.code, TSStatusCode::SuccessStatus.code());

    let set_st: TsStatus = rpc_call_binary(
        &mut stream,
        "setSchemaTemplate",
        4,
        &TsSetSchemaTemplateReq {
            session_id: sid,
            template_name: "t_rpc".into(),
            prefix_path: "root.rpc_tpl".into(),
        },
    )
    .await;
    assert_eq!(set_st.code, TSStatusCode::SuccessStatus.code());

    let act_st: TsStatus = rpc_call_binary(
        &mut stream,
        "createTimeseriesUsingSchemaTemplate",
        5,
        &TCreateTimeseriesUsingSchemaTemplateReq {
            session_id: sid,
            device_path_list: vec!["root.rpc_tpl.d1".into()],
        },
    )
    .await;
    assert_eq!(act_st.code, TSStatusCode::SuccessStatus.code());

    // Query measurements (query_type=3) and paths using (query_type=5).
    let q_meas: TsQueryTemplateResp = rpc_call_binary(
        &mut stream,
        "querySchemaTemplate",
        6,
        &TsQueryTemplateReq {
            session_id: sid,
            name: "t_rpc".into(),
            query_type: 3,
            measurement: None,
        },
    )
    .await;
    assert_eq!(q_meas.status.code, TSStatusCode::SuccessStatus.code());
    assert_eq!(q_meas.measurements.unwrap().len(), 2);

    let q_using: TsQueryTemplateResp = rpc_call_binary(
        &mut stream,
        "querySchemaTemplate",
        7,
        &TsQueryTemplateReq {
            session_id: sid,
            name: "t_rpc".into(),
            query_type: 5,
            measurement: None,
        },
    )
    .await;
    assert_eq!(q_using.status.code, TSStatusCode::SuccessStatus.code());
    assert_eq!(q_using.measurements.unwrap(), vec!["root.rpc_tpl.d1"]);

    // Deactivate via SQL, then unset & drop via Thrift RPCs.
    let deact: TsExecuteStatementResp = rpc_call_binary(
        &mut stream,
        "executeStatementV2",
        8,
        &TsExecuteStatementReq {
            session_id: sid,
            statement: "DEACTIVATE SCHEMA TEMPLATE t_rpc FROM root.rpc_tpl.d1".into(),
            statement_id: 2,
            ..Default::default()
        },
    )
    .await;
    assert_eq!(deact.status.code, TSStatusCode::SuccessStatus.code());

    let unset_st: TsStatus = rpc_call_binary(
        &mut stream,
        "unsetSchemaTemplate",
        9,
        &TsUnsetSchemaTemplateReq {
            session_id: sid,
            prefix_path: "root.rpc_tpl".into(),
            template_name: "t_rpc".into(),
        },
    )
    .await;
    assert_eq!(unset_st.code, TSStatusCode::SuccessStatus.code());

    let drop_st: TsStatus = rpc_call_binary(
        &mut stream,
        "dropSchemaTemplate",
        10,
        &TsDropSchemaTemplateReq {
            session_id: sid,
            template_name: "t_rpc".into(),
        },
    )
    .await;
    assert_eq!(drop_st.code, TSStatusCode::SuccessStatus.code());

    let _ = shutdown_tx.send(true);
    let _ = handle.await;
}

#[test]
fn tree_logical_view_crud_transparent_query_and_restart() {
    let dir = TempDir::new().unwrap();
    {
        let srv = ClientRpcServer::open(dir.path()).unwrap();
        let sid = open_session(&srv, "tree");

        must_ok(&srv, sid, "CREATE DATABASE root.plant");
        must_ok(
            &srv,
            sid,
            "CREATE TIMESERIES root.plant.m1.temp WITH DATATYPE=DOUBLE",
        );
        must_ok(
            &srv,
            sid,
            "CREATE TIMESERIES root.plant.m1.press WITH DATATYPE=DOUBLE",
        );
        must_ok(
            &srv,
            sid,
            "INSERT INTO root.plant.m1(timestamp, temp, press) VALUES (1000, 21.5, 101.2), (2000, 23.5, 102.4)",
        );

        must_ok(
            &srv,
            sid,
            "CREATE VIEW root.views.line1(t, p) AS root.plant.m1(temp, press)",
        );
        let views = decode_rows(&must_ok(&srv, sid, "SHOW VIEW root.views.**"));
        assert_eq!(views.len(), 2);

        // Query transparently through the Tree Logical View!
        let q_resp = must_ok(&srv, sid, "SELECT t, p FROM root.views.line1");
        let cols: Vec<String> = q_resp
            .columns
            .as_deref()
            .unwrap()
            .iter()
            .map(|c| c.to_string())
            .collect();
        assert_eq!(cols, vec!["root.views.line1.t", "root.views.line1.p"]);
        let rows = decode_rows(&q_resp);
        assert_eq!(rows.len(), 2);
        assert!((as_f64(&rows[0][0]) - 21.5).abs() < 1e-9);
        assert!((as_f64(&rows[1][1]) - 102.4).abs() < 1e-9);

        // Aggregation over logical view.
        let agg = decode_rows(&must_ok(&srv, sid, "SELECT AVG(t) FROM root.views.line1"));
        assert!((as_f64(&agg[0][0]) - 22.5).abs() < 1e-9);

        must_ok(&srv, sid, "FLUSH");
    }

    // Restart and verify Tree Logical View survives & ALTER/DROP work.
    let srv2 = ClientRpcServer::open(dir.path()).unwrap();
    let sid2 = open_session(&srv2, "tree");
    let rows2 = decode_rows(&must_ok(&srv2, sid2, "SELECT t FROM root.views.line1"));
    assert_eq!(rows2.len(), 2);
    assert!((as_f64(&rows2[0][0]) - 21.5).abs() < 1e-9);

    must_ok(
        &srv2,
        sid2,
        "ALTER VIEW root.views.line1.t AS root.plant.m1.press",
    );
    let altered = decode_rows(&must_ok(&srv2, sid2, "SELECT t FROM root.views.line1"));
    assert!((as_f64(&altered[0][0]) - 101.2).abs() < 1e-9);

    must_ok(&srv2, sid2, "DROP VIEW root.views.line1.**");
    assert!(decode_rows(&must_ok(&srv2, sid2, "SHOW VIEW root.views.**")).is_empty());
}

#[test]
fn table_view_backtick_nested_expansion_and_restart_persistence() {
    let dir = TempDir::new().unwrap();
    {
        let srv = ClientRpcServer::open(dir.path()).unwrap();
        let sid = open_session(&srv, "table");

        must_ok(&srv, sid, "CREATE DATABASE view_db");
        must_ok(&srv, sid, "USE view_db");
        must_ok(
            &srv,
            sid,
            "CREATE TABLE sensors (dev STRING TAG, temp DOUBLE FIELD)",
        );
        must_ok(
            &srv,
            sid,
            "INSERT INTO sensors(time, dev, temp) VALUES \
             (1000, 'd1', 25.0), \
             (2000, 'd1', 35.0), \
             (3000, 'd1', 45.0), \
             (4000, 'd2', 32.0)",
        );

        // Simple Table View + nested Table View with backtick special characters (`hot-view.v1`).
        must_ok(
            &srv,
            sid,
            "CREATE VIEW hot_sensors AS SELECT time, dev, temp FROM sensors WHERE temp > 30.0",
        );
        must_ok(
            &srv,
            sid,
            "CREATE OR REPLACE VIEW `hot-view.v1` AS SELECT dev, COUNT(*) AS cnt, MAX(temp) AS max_t FROM hot_sensors GROUP BY dev",
        );

        let views = decode_rows(&must_ok(&srv, sid, "SHOW VIEWS"));
        assert_eq!(views.len(), 2);

        let show_create = decode_rows(&must_ok(&srv, sid, "SHOW CREATE VIEW `hot-view.v1`"));
        assert_eq!(as_str(&show_create[0][0]), "hot-view.v1");
        assert!(as_str(&show_create[0][1]).contains("`hot-view.v1`"));

        let hot = decode_rows(&must_ok(
            &srv,
            sid,
            "SELECT time, dev, temp FROM hot_sensors ORDER BY time",
        ));
        assert_eq!(hot.len(), 3);
        assert_eq!(as_i64(&hot[0][0]), 2000);
        assert!((as_f64(&hot[1][2]) - 45.0).abs() < 1e-9);

        // Query nested backtick-quoted view directly!
        let nested = decode_rows(&must_ok(
            &srv,
            sid,
            "SELECT dev, cnt, max_t FROM `hot-view.v1` ORDER BY dev",
        ));
        assert_eq!(nested.len(), 2);
        assert_eq!(as_str(&nested[0][0]), "d1");
        assert_eq!(as_i64(&nested[0][1]), 2);
        assert!((as_f64(&nested[0][2]) - 45.0).abs() < 1e-9);
        assert_eq!(as_str(&nested[1][0]), "d2");
        assert_eq!(as_i64(&nested[1][1]), 1);

        // EXPLAIN ANALYZE also transparently expands Table Views.
        let explain = decode_rows(&must_ok(
            &srv,
            sid,
            "EXPLAIN ANALYZE SELECT * FROM hot_sensors",
        ));
        let explain_text = explain
            .iter()
            .map(|r| as_str(&r[0]))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(explain_text.contains("output_rows: 3"));

        must_ok(&srv, sid, "FLUSH");
    }

    // Restart DataNode and verify Table Views persist across restart!
    let srv2 = ClientRpcServer::open(dir.path()).unwrap();
    let sid2 = open_session(&srv2, "table");
    must_ok(&srv2, sid2, "USE view_db");
    let persisted = decode_rows(&must_ok(
        &srv2,
        sid2,
        "SELECT dev, cnt, max_t FROM `hot-view.v1` ORDER BY dev",
    ));
    assert_eq!(persisted.len(), 2);
    assert_eq!(as_i64(&persisted[0][1]), 2);

    must_ok(&srv2, sid2, "DROP VIEW IF EXISTS `hot-view.v1`");
    must_ok(&srv2, sid2, "DROP VIEW hot_sensors");
    assert!(decode_rows(&must_ok(&srv2, sid2, "SHOW VIEWS")).is_empty());
}
