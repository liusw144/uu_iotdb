// Integration tests for M5.2 (Subscription Streaming Pub/Sub):
// - SQL lifecycle: `CREATE TOPIC [IF NOT EXISTS]`, `SHOW TOPICS`, `SHOW CREATE TOPIC`,
//   `SHOW SUBSCRIPTIONS`, `DROP TOPIC [IF EXISTS]` across Tree & Table REST endpoints + RBAC
// - Live TCP Thrift `pipeSubscribe` protocol (`Handshake`, `Heartbeat`, `Subscribe`, `Poll`,
//   disconnect without `Commit` -> exact redelivery, `Commit`/ACK persistence across restart,
//   `Unsubscribe`, `Close`) reusing M5.1 `PipeEventHub` stream filtering.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream as StdTcpStream;
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_common::TSStatusCode;
use iotdb_datanode::{
    ClientRpcServer, PipeSubscribeRequestType, RestServer, SubscribeCommitBody,
    SubscribeHandshakeBody, SubscribePollBody, SubscribeTopicsBody, SubscriptionDeliveryEnvelope,
};
use iotdb_thrift::client::{TPipeSubscribeReq, TPipeSubscribeResp};
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::{
    Message, TInputProtocol, TMessageIdentifier, TMessageType, TOutputProtocol, TStructIdentifier,
    TType,
};
use iotdb_thrift::pilota::FastStr;
use serde_json::Value;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn b64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3F) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 0x3F) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

async fn rest_post(
    addr: std::net::SocketAddr,
    path: &str,
    user: &str,
    pass: &str,
    body_json: &str,
) -> Value {
    let creds = b64_encode(format!("{user}:{pass}").as_bytes());
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {creds}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_json}",
        body_json.len()
    );
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    s.read_to_end(&mut buf).await.unwrap();
    let raw = String::from_utf8_lossy(&buf);
    let (_, body) = raw
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| panic!("invalid HTTP response: {raw}"));
    serde_json::from_str(body).unwrap_or_else(|e| panic!("invalid JSON `{body}`: {e}"))
}

fn thrift_pipe_subscribe_on_stream(
    s: &mut StdTcpStream,
    op: PipeSubscribeRequestType,
    body: Vec<u8>,
) -> TPipeSubscribeResp {
    let req = TPipeSubscribeReq {
        version: 1,
        r#type: op as i16,
        body: if body.is_empty() {
            None
        } else {
            Some(Bytes::from(body))
        },
    };
    let mut payload = BytesMut::new();
    {
        let mut oprot = TBinaryProtocol::new(&mut payload, true);
        oprot
            .write_message_begin(&TMessageIdentifier {
                name: FastStr::from("pipeSubscribe"),
                message_type: TMessageType::Call,
                sequence_number: 1,
            })
            .unwrap();
        oprot
            .write_struct_begin(&TStructIdentifier {
                name: "pipeSubscribe_args",
            })
            .unwrap();
        // Use field ID -1 matching official Apache Thrift clients for unnumbered RPC args.
        oprot.write_field_begin(TType::Struct, -1).unwrap();
        req.encode(&mut oprot).unwrap();
        oprot.write_field_end().unwrap();
        oprot.write_field_stop().unwrap();
        oprot.write_struct_end().unwrap();
        oprot.write_message_end().unwrap();
    }
    let mut wire = BytesMut::with_capacity(4 + payload.len());
    wire.put_i32(payload.len() as i32);
    wire.put_slice(&payload);
    s.write_all(&wire).unwrap();
    s.flush().unwrap();

    let mut len_buf = [0u8; 4];
    s.read_exact(&mut len_buf).unwrap();
    let rlen = i32::from_be_bytes(len_buf) as usize;
    let mut rbody = vec![0u8; rlen];
    s.read_exact(&mut rbody).unwrap();
    let mut raw = Bytes::from(rbody);
    let mut iprot = TBinaryProtocol::new(&mut raw, true);
    let _ = iprot.read_message_begin().unwrap();
    iprot.read_struct_begin().unwrap();
    let mut resp = TPipeSubscribeResp::default();
    loop {
        let f = iprot.read_field_begin().unwrap();
        if f.field_type == TType::Stop {
            break;
        }
        if f.id == Some(0) {
            resp = TPipeSubscribeResp::decode(&mut iprot).unwrap();
        } else {
            iprot.skip(f.field_type).unwrap();
        }
        iprot.read_field_end().unwrap();
    }
    resp
}

fn thrift_pipe_subscribe_call(
    port: u16,
    op: PipeSubscribeRequestType,
    body: Vec<u8>,
) -> TPipeSubscribeResp {
    let mut s = StdTcpStream::connect(("127.0.0.1", port)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    if op != PipeSubscribeRequestType::Handshake {
        let hs = thrift_pipe_subscribe_on_stream(
            &mut s,
            PipeSubscribeRequestType::Handshake,
            serde_json::to_vec(&SubscribeHandshakeBody {
                consumer_id: "c1".into(),
                consumer_group_id: "cg1".into(),
                username: "root".into(),
                password: "root".into(),
            })
            .unwrap(),
        );
        assert_eq!(hs.status.code, 200);
    }
    thrift_pipe_subscribe_on_stream(&mut s, op, body)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscription_sql_lifecycle_and_rbac() {
    let dir = tempdir().unwrap();
    let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    server.auth.create_user("guest", "guest123").unwrap();

    let rest_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_addr = rest_l.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    tokio::spawn({
        let r = Arc::new(RestServer::new(Arc::clone(&server)));
        let rx = rx.clone();
        async move {
            let _ = r.serve(rest_l, rx).await;
        }
    });

    // 1. RBAC: unprivileged guest denied CREATE TOPIC and SHOW TOPICS.
    let denied_create = rest_post(
        rest_addr,
        "/rest/v2/nonQuery",
        "guest",
        "guest123",
        r#"{"sql":"CREATE TOPIC t_deny WITH ('path'='root.sub.**')"}"#,
    )
    .await;
    assert_eq!(denied_create["code"], TSStatusCode::NoPermission.code());

    let denied_show = rest_post(
        rest_addr,
        "/rest/table/v1/query",
        "guest",
        "guest123",
        r#"{"sql":"SHOW TOPICS"}"#,
    )
    .await;
    assert_eq!(denied_show["code"], TSStatusCode::NoPermission.code());

    // 2. CREATE TOPIC + IF NOT EXISTS idempotency + duplicate error.
    let r = rest_post(
        rest_addr,
        "/rest/v2/nonQuery",
        "root",
        "root",
        r#"{"sql":"CREATE TOPIC t_demo WITH ('path'='root.demo.**', 'format'='TabletDataSet')"}"#,
    )
    .await;
    assert_eq!(r["code"], 200, "{r}");

    let dup = rest_post(
        rest_addr,
        "/rest/v2/nonQuery",
        "root",
        "root",
        r#"{"sql":"CREATE TOPIC t_demo WITH ('path'='root.demo.**')"}"#,
    )
    .await;
    assert_eq!(dup["code"], TSStatusCode::CreateTopicError.code(), "{dup}");

    let ine = rest_post(
        rest_addr,
        "/rest/table/v1/nonQuery",
        "root",
        "root",
        r#"{"sql":"CREATE TOPIC IF NOT EXISTS t_demo WITH ('path'='root.demo.**')"}"#,
    )
    .await;
    assert_eq!(ine["code"], 200, "{ine}");

    // 3. SHOW TOPICS + SHOW CREATE TOPIC across Table REST endpoint.
    let show = rest_post(
        rest_addr,
        "/rest/table/v1/query",
        "root",
        "root",
        r#"{"sql":"SHOW TOPICS t_demo"}"#,
    )
    .await;
    assert_eq!(show["dataset"][0][0], "t_demo", "{show}");
    assert!(
        show["dataset"][0][1]
            .as_str()
            .unwrap()
            .contains("root.demo.**"),
        "{show}"
    );

    let show_create = rest_post(
        rest_addr,
        "/rest/table/v1/query",
        "root",
        "root",
        r#"{"sql":"SHOW CREATE TOPIC t_demo"}"#,
    )
    .await;
    assert!(
        show_create["dataset"][0][1]
            .as_str()
            .unwrap()
            .starts_with("CREATE TOPIC t_demo"),
        "{show_create}"
    );

    // 4. DROP TOPIC + IF EXISTS.
    let drop_ok = rest_post(
        rest_addr,
        "/rest/v2/nonQuery",
        "root",
        "root",
        r#"{"sql":"DROP TOPIC t_demo"}"#,
    )
    .await;
    assert_eq!(drop_ok["code"], 200);

    let drop_ie = rest_post(
        rest_addr,
        "/rest/table/v1/nonQuery",
        "root",
        "root",
        r#"{"sql":"DROP TOPIC IF EXISTS t_demo"}"#,
    )
    .await;
    assert_eq!(drop_ie["code"], 200);

    let _ = tx.send(true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscription_live_thrift_poll_redelivery_commit_and_restart_persistence() {
    let dir = tempdir().unwrap();

    // --- Phase 1: Boot DataNode, create topic, subscribe, write, poll, test unacked redelivery, commit ---
    let highest_committed_idx = {
        let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
        let thrift_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let thrift_port = thrift_l.local_addr().unwrap().port();
        let rest_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rest_addr = rest_l.local_addr().unwrap();
        let (tx, rx) = tokio::sync::watch::channel(false);
        let h_thrift = tokio::spawn({
            let s = Arc::clone(&server);
            let rx = rx.clone();
            async move {
                let _ = s.serve(thrift_l, rx).await;
            }
        });
        let h_rest = tokio::spawn({
            let r = Arc::new(RestServer::new(Arc::clone(&server)));
            let rx = rx.clone();
            async move {
                let _ = r.serve(rest_l, rx).await;
            }
        });

        // Create topic matching `root.sub.**`.
        let cr = rest_post(
            rest_addr,
            "/rest/v2/nonQuery",
            "root",
            "root",
            r#"{"sql":"CREATE TOPIC t_sub WITH ('path'='root.sub.**')"}"#,
        )
        .await;
        assert_eq!(cr["code"], 200, "{cr}");

        // Invalid handshake rejected.
        let bad_hs = tokio::task::spawn_blocking(move || {
            thrift_pipe_subscribe_call(
                thrift_port,
                PipeSubscribeRequestType::Handshake,
                serde_json::to_vec(&SubscribeHandshakeBody {
                    consumer_id: "c1".into(),
                    consumer_group_id: "cg1".into(),
                    username: "root".into(),
                    password: "wrong".into(),
                })
                .unwrap(),
            )
        })
        .await
        .unwrap();
        assert_ne!(bad_hs.status.code, TSStatusCode::SuccessStatus.code());

        // Valid handshake + subscribe consumer c1 in group cg1.
        let sub_resp = tokio::task::spawn_blocking(move || {
            let hs = thrift_pipe_subscribe_call(
                thrift_port,
                PipeSubscribeRequestType::Handshake,
                serde_json::to_vec(&SubscribeHandshakeBody {
                    consumer_id: "c1".into(),
                    consumer_group_id: "cg1".into(),
                    username: "root".into(),
                    password: "root".into(),
                })
                .unwrap(),
            );
            assert_eq!(hs.status.code, 200);
            thrift_pipe_subscribe_call(
                thrift_port,
                PipeSubscribeRequestType::Subscribe,
                serde_json::to_vec(&SubscribeTopicsBody {
                    consumer_id: "c1".into(),
                    consumer_group_id: "cg1".into(),
                    topic_names: vec!["t_sub".into()],
                })
                .unwrap(),
            )
        })
        .await
        .unwrap();
        assert_eq!(sub_resp.status.code, 200);

        // Verify SHOW SUBSCRIPTIONS ON t_sub shows cg1 / c1.
        let show_subs = rest_post(
            rest_addr,
            "/rest/table/v1/query",
            "root",
            "root",
            r#"{"sql":"SHOW SUBSCRIPTIONS ON t_sub"}"#,
        )
        .await;
        assert_eq!(show_subs["dataset"][0][0], "t_sub", "{show_subs}");
        assert_eq!(show_subs["dataset"][0][1], "cg1", "{show_subs}");
        assert!(
            show_subs["dataset"][0][2].as_str().unwrap().contains("c1"),
            "{show_subs}"
        );

        // Write 3 matching points to `root.sub.d1` and 1 non-matching point to `root.other.d9`.
        for (sql, _) in [
            ("CREATE DATABASE root.sub", 0),
            ("CREATE DATABASE root.other", 0),
            (
                "INSERT INTO root.sub.d1(timestamp, s1) VALUES (1000, 10.5)",
                1,
            ),
            (
                "INSERT INTO root.other.d9(timestamp, s1) VALUES (1500, 99.9)",
                0,
            ),
            (
                "INSERT INTO root.sub.d1(timestamp, s1) VALUES (2000, 20.5)",
                1,
            ),
            (
                "INSERT INTO root.sub.d1(timestamp, s1) VALUES (3000, 30.5)",
                1,
            ),
        ] {
            let r = rest_post(
                rest_addr,
                "/rest/v2/nonQuery",
                "root",
                "root",
                &serde_json::json!({ "sql": sql }).to_string(),
            )
            .await;
            assert_eq!(r["code"], 200, "sql={sql}, resp={r}");
        }

        // First Poll: receives all 3 matching events; none from `root.other.d9`.
        let poll1 = tokio::task::spawn_blocking(move || {
            thrift_pipe_subscribe_call(
                thrift_port,
                PipeSubscribeRequestType::Poll,
                serde_json::to_vec(&SubscribePollBody {
                    consumer_id: "c1".into(),
                    consumer_group_id: "cg1".into(),
                    topic_names: vec!["t_sub".into()],
                    max_messages: 16,
                })
                .unwrap(),
            )
        })
        .await
        .unwrap();
        assert_eq!(poll1.status.code, 200);
        let frames1 = poll1.body.unwrap_or_default();
        assert_eq!(frames1.len(), 3, "expected 3 matching subscription events");
        let envs1: Vec<SubscriptionDeliveryEnvelope> = frames1
            .iter()
            .map(|b| serde_json::from_slice(b).unwrap())
            .collect();
        assert!(envs1.iter().all(|e| e.device == "root.sub.d1"));

        // Simulate client disconnect WITHOUT Commit: a fresh connection polling again
        // MUST receive the exact same 3 uncommitted messages (at-least-once redelivery).
        let poll2 = tokio::task::spawn_blocking(move || {
            thrift_pipe_subscribe_call(
                thrift_port,
                PipeSubscribeRequestType::Poll,
                serde_json::to_vec(&SubscribePollBody {
                    consumer_id: "c1".into(),
                    consumer_group_id: "cg1".into(),
                    topic_names: vec![],
                    max_messages: 16,
                })
                .unwrap(),
            )
        })
        .await
        .unwrap();
        assert_eq!(poll2.status.code, 200);
        let frames2 = poll2.body.unwrap_or_default();
        assert_eq!(frames2.len(), 3, "unacked messages must be redelivered");
        let envs2: Vec<SubscriptionDeliveryEnvelope> = frames2
            .iter()
            .map(|b| serde_json::from_slice(b).unwrap())
            .collect();
        assert_eq!(
            envs1.iter().map(|e| e.commit_index).collect::<Vec<_>>(),
            envs2.iter().map(|e| e.commit_index).collect::<Vec<_>>()
        );

        let max_idx = envs2.iter().map(|e| e.commit_index).max().unwrap();

        // Commit (ACK) up to max_idx -> next Poll must return 0 messages.
        let poll3 = tokio::task::spawn_blocking(move || {
            let mut commits = BTreeMap::new();
            commits.insert("t_sub".to_string(), max_idx);
            let ack = thrift_pipe_subscribe_call(
                thrift_port,
                PipeSubscribeRequestType::Commit,
                serde_json::to_vec(&SubscribeCommitBody {
                    consumer_id: "c1".into(),
                    consumer_group_id: "cg1".into(),
                    commits,
                })
                .unwrap(),
            );
            assert_eq!(ack.status.code, 200);
            thrift_pipe_subscribe_call(
                thrift_port,
                PipeSubscribeRequestType::Poll,
                serde_json::to_vec(&SubscribePollBody {
                    consumer_id: "c1".into(),
                    consumer_group_id: "cg1".into(),
                    topic_names: vec!["t_sub".into()],
                    max_messages: 16,
                })
                .unwrap(),
            )
        })
        .await
        .unwrap();
        assert_eq!(poll3.status.code, 200);
        assert!(
            poll3.body.unwrap_or_default().is_empty(),
            "committed messages must not be redelivered"
        );

        let _ = tx.send(true);
        let _ = h_thrift.await;
        let _ = h_rest.await;
        drop(server);
        max_idx
    };

    // --- Phase 2: Reopen DataNode from same data_dir, verify persisted topics & committed offsets ---
    {
        let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
        let thrift_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let thrift_port = thrift_l.local_addr().unwrap().port();
        let rest_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rest_addr = rest_l.local_addr().unwrap();
        let (tx, rx) = tokio::sync::watch::channel(false);
        let h_thrift = tokio::spawn({
            let s = Arc::clone(&server);
            let rx = rx.clone();
            async move {
                let _ = s.serve(thrift_l, rx).await;
            }
        });
        let h_rest = tokio::spawn({
            let r = Arc::new(RestServer::new(Arc::clone(&server)));
            let rx = rx.clone();
            async move {
                let _ = r.serve(rest_l, rx).await;
            }
        });

        // Persisted topic still visible after restart.
        let show = rest_post(
            rest_addr,
            "/rest/table/v1/query",
            "root",
            "root",
            r#"{"sql":"SHOW TOPICS"}"#,
        )
        .await;
        assert_eq!(show["dataset"][0][0], "t_sub", "{show}");

        // Poll immediately after restart returns 0 (committed offset persisted).
        let poll_empty = tokio::task::spawn_blocking(move || {
            thrift_pipe_subscribe_call(
                thrift_port,
                PipeSubscribeRequestType::Poll,
                serde_json::to_vec(&SubscribePollBody {
                    consumer_id: "c1".into(),
                    consumer_group_id: "cg1".into(),
                    topic_names: vec!["t_sub".into()],
                    max_messages: 16,
                })
                .unwrap(),
            )
        })
        .await
        .unwrap();
        assert_eq!(poll_empty.status.code, 200);
        assert!(poll_empty.body.unwrap_or_default().is_empty());

        // Write a new point after restart -> must be delivered cleanly (new commit_index > 0).
        let w = rest_post(
            rest_addr,
            "/rest/v2/nonQuery",
            "root",
            "root",
            r#"{"sql":"INSERT INTO root.sub.d1(timestamp, s1) VALUES (4000, 40.5)"}"#,
        )
        .await;
        assert_eq!(w["code"], 200, "{w}");

        let poll_after = tokio::task::spawn_blocking(move || {
            thrift_pipe_subscribe_call(
                thrift_port,
                PipeSubscribeRequestType::Poll,
                serde_json::to_vec(&SubscribePollBody {
                    consumer_id: "c1".into(),
                    consumer_group_id: "cg1".into(),
                    topic_names: vec!["t_sub".into()],
                    max_messages: 16,
                })
                .unwrap(),
            )
        })
        .await
        .unwrap();
        assert_eq!(poll_after.status.code, 200);
        let frames = poll_after.body.unwrap_or_default();
        assert_eq!(
            frames.len(),
            1,
            "new write after restart must be delivered (prev committed={highest_committed_idx})"
        );

        // Unsubscribe & drop topic cleanly.
        let unsub = tokio::task::spawn_blocking(move || {
            let u = thrift_pipe_subscribe_call(
                thrift_port,
                PipeSubscribeRequestType::Unsubscribe,
                serde_json::to_vec(&SubscribeTopicsBody {
                    consumer_id: "c1".into(),
                    consumer_group_id: "cg1".into(),
                    topic_names: vec!["t_sub".into()],
                })
                .unwrap(),
            );
            assert_eq!(u.status.code, 200);
            thrift_pipe_subscribe_call(thrift_port, PipeSubscribeRequestType::Close, Vec::new())
        })
        .await
        .unwrap();
        assert_eq!(unsub.status.code, 200);

        let drop_t = rest_post(
            rest_addr,
            "/rest/v2/nonQuery",
            "root",
            "root",
            r#"{"sql":"DROP TOPIC t_sub"}"#,
        )
        .await;
        assert_eq!(drop_t["code"], 200);

        let _ = tx.send(true);
        let _ = h_thrift.await;
        let _ = h_rest.await;
    }
}
