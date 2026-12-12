// End-to-end integration tests for pure-Rust TLS 1.2/1.3 & mutual TLS (mTLS):
// 1. HTTPS REST (/ping, INSERT, SELECT) over one-way TLS
// 2. Mutual TLS (mTLS): rejects client without certificate, accepts client with valid CA-signed cert
// 3. MQTTS (MQTT 3.1.1 CONNECT/CONNACK) over pure-Rust TLS

use std::path::PathBuf;
use std::sync::Arc;

use iotdb_datanode::{
    build_tls_acceptor, build_tls_connector, ClientRpcServer, MqttBrokerServer, RestServer,
    TlsServerConfig,
};
use rustls::pki_types::ServerName;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("tls")
}

async fn https_request(
    addr: std::net::SocketAddr,
    connector: &tokio_rustls::TlsConnector,
    raw_http: &str,
) -> anyhow::Result<String> {
    let tcp = TcpStream::connect(addr).await?;
    let domain = ServerName::try_from("localhost")?;
    let mut tls_stream = connector.connect(domain, tcp).await?;
    tls_stream.write_all(raw_http.as_bytes()).await?;
    tls_stream.flush().await?;
    let mut resp = Vec::new();
    tls_stream.read_to_end(&mut resp).await?;
    Ok(String::from_utf8_lossy(&resp).to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rest_https_one_way_tls_insert_and_query() {
    let fdir = fixture_dir();
    let acceptor = build_tls_acceptor(&TlsServerConfig {
        cert_path: fdir.join("server.crt"),
        key_path: fdir.join("server.key"),
        client_ca_path: None,
    })
    .unwrap();
    let connector = build_tls_connector(&fdir.join("ca.crt"), None).unwrap();

    let dir = tempfile::tempdir().unwrap();
    let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let rest = Arc::new(RestServer::new(Arc::clone(&server)));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let handle = tokio::spawn({
        let r = Arc::clone(&rest);
        async move {
            let _ = r.serve_with_tls(listener, Some(acceptor), rx).await;
        }
    });

    // 1. HTTPS GET /ping
    let ping = https_request(
        addr,
        &connector,
        "GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await
    .unwrap();
    assert!(ping.starts_with("HTTP/1.1 200 OK"), "{ping}");
    assert!(ping.contains("SUCCESS_STATUS"), "{ping}");

    // 2. HTTPS POST /rest/v2/nonQuery (INSERT)
    let ins_body = r#"{"sql":"INSERT INTO root.tls_db.d1(timestamp, temp) VALUES (1000, 42.5)"}"#;
    let ins_req = format!(
        "POST /rest/v2/nonQuery HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic cm9vdDpyb290\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{ins_body}",
        ins_body.len()
    );
    let ins_resp = https_request(addr, &connector, &ins_req).await.unwrap();
    assert!(ins_resp.contains("\"code\":200"), "{ins_resp}");

    // 3. HTTPS POST /rest/v2/query (SELECT)
    let q_body = r#"{"sql":"SELECT temp FROM root.tls_db.d1"}"#;
    let q_req = format!(
        "POST /rest/v2/query HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic cm9vdDpyb290\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{q_body}",
        q_body.len()
    );
    let q_resp = https_request(addr, &connector, &q_req).await.unwrap();
    assert!(q_resp.contains("42.5"), "{q_resp}");

    let _ = tx.send(true);
    let _ = handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rest_mtls_rejects_unauthenticated_client_and_accepts_valid_client_cert() {
    let fdir = fixture_dir();
    let acceptor = build_tls_acceptor(&TlsServerConfig {
        cert_path: fdir.join("server.crt"),
        key_path: fdir.join("server.key"),
        client_ca_path: Some(fdir.join("ca.crt")),
    })
    .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let rest = Arc::new(RestServer::new(Arc::clone(&server)));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let handle = tokio::spawn({
        let r = Arc::clone(&rest);
        async move {
            let _ = r.serve_with_tls(listener, Some(acceptor), rx).await;
        }
    });

    // 1. Client WITHOUT client certificate must fail mTLS handshake or receive EOF/alert.
    let no_cert_conn = build_tls_connector(&fdir.join("ca.crt"), None).unwrap();
    let res_no_cert = https_request(
        addr,
        &no_cert_conn,
        "GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(
        res_no_cert.is_err() || !res_no_cert.as_ref().unwrap().contains("200 OK"),
        "expected mTLS rejection without client cert, got {res_no_cert:?}"
    );

    // 2. Client WITH valid CA-signed client cert succeeds!
    let client_crt = fdir.join("client.crt");
    let client_key = fdir.join("client.key");
    let mtls_conn =
        build_tls_connector(&fdir.join("ca.crt"), Some((&client_crt, &client_key))).unwrap();
    let ok = https_request(
        addr,
        &mtls_conn,
        "GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await
    .unwrap();
    assert!(ok.starts_with("HTTP/1.1 200 OK"), "{ok}");

    let _ = tx.send(true);
    let _ = handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mqtt_broker_connect_connack_over_tls() {
    let fdir = fixture_dir();
    let acceptor = build_tls_acceptor(&TlsServerConfig {
        cert_path: fdir.join("server.crt"),
        key_path: fdir.join("server.key"),
        client_ca_path: None,
    })
    .unwrap();
    let connector = build_tls_connector(&fdir.join("ca.crt"), None).unwrap();

    let dir = tempfile::tempdir().unwrap();
    let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let mqtt = Arc::new(MqttBrokerServer::new(Arc::clone(&server)));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let handle = tokio::spawn({
        let m = Arc::clone(&mqtt);
        async move {
            let _ = m.serve_with_tls(listener, Some(acceptor), rx).await;
        }
    });

    // Build MQTT 3.1.1 CONNECT packet with username="root", password="root".
    let mut payload = Vec::new();
    // Protocol Name "MQTT", Level 4, Flags 0xC2 (username+password+clean), KeepAlive 60
    payload.extend_from_slice(&[0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0xC2, 0x00, 0x3C]);
    // Client ID "c1"
    payload.extend_from_slice(&[0x00, 0x02, b'c', b'1']);
    // Username "root"
    payload.extend_from_slice(&[0x00, 0x04, b'r', b'o', b'o', b't']);
    // Password "root"
    payload.extend_from_slice(&[0x00, 0x04, b'r', b'o', b'o', b't']);
    let mut pkt = vec![0x10, payload.len() as u8];
    pkt.extend_from_slice(&payload);

    let tcp = TcpStream::connect(addr).await.unwrap();
    let domain = ServerName::try_from("localhost").unwrap();
    let mut tls = connector.connect(domain, tcp).await.unwrap();
    tls.write_all(&pkt).await.unwrap();
    tls.flush().await.unwrap();

    let mut connack = [0u8; 4];
    tls.read_exact(&mut connack).await.unwrap();
    assert_eq!(connack, [0x20, 0x02, 0x00, 0x00]);

    let _ = tx.send(true);
    let _ = handle.await;
}
