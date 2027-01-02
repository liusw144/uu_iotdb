// Integration tests for M6.2:
// - Zero-downtime TLS certificate hot-reloading (`HotReloadCertResolver`) over a live HTTPS
//   listener, including fault-tolerant rejection of partial/corrupt PEM writes mid-rotation
// - Pure-Rust RFC 4511 LDAP v3 Simple Bind external authentication (`LdapAuthProvider`)
//   against a real TCP mock LDAP server, preserving local `root` bootstrap access.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use iotdb_datanode::{
    build_hot_reload_tls_acceptor, build_tls_connector, ClientRpcServer, LdapAuthConfig,
    LdapAuthProvider, RestServer, TlsServerConfig,
};
use rustls::pki_types::ServerName;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("tls")
}

async fn https_ping(
    addr: std::net::SocketAddr,
    connector: &tokio_rustls::TlsConnector,
) -> anyhow::Result<String> {
    let tcp = TcpStream::connect(addr).await?;
    let domain = ServerName::try_from("localhost")?;
    let mut tls_stream = connector.connect(domain, tcp).await?;
    tls_stream
        .write_all(b"GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await?;
    tls_stream.flush().await?;
    let mut resp = Vec::new();
    tls_stream.read_to_end(&mut resp).await?;
    Ok(String::from_utf8_lossy(&resp).to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_certificate_hot_reload_zero_downtime_and_corrupt_write_resilience() {
    let fdir = fixture_dir();
    let dir = tempdir().unwrap();
    let cert_file = dir.path().join("live_server.crt");
    let key_file = dir.path().join("live_server.key");
    let orig_cert = std::fs::read_to_string(fdir.join("server.crt")).unwrap();
    let orig_key = std::fs::read_to_string(fdir.join("server.key")).unwrap();
    std::fs::write(&cert_file, &orig_cert).unwrap();
    std::fs::write(&key_file, &orig_key).unwrap();

    let (acceptor, resolver) = build_hot_reload_tls_acceptor(
        &TlsServerConfig {
            cert_path: cert_file.clone(),
            key_path: key_file.clone(),
            client_ca_path: None,
        },
        Duration::from_millis(30),
    )
    .unwrap();
    let connector = build_tls_connector(&fdir.join("ca.crt"), None).unwrap();

    let server = Arc::new(ClientRpcServer::open(dir.path().join("dn")).unwrap());
    let rest = Arc::new(RestServer::new(Arc::clone(&server)));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let h_watch = resolver.spawn_watch_loop(rx.clone());
    let h_rest = tokio::spawn({
        let r = Arc::clone(&rest);
        async move {
            let _ = r.serve_with_tls(listener, Some(acceptor), rx).await;
        }
    });

    // 1. Initial HTTPS connection succeeds.
    let r1 = https_ping(addr, &connector).await.unwrap();
    assert!(r1.starts_with("HTTP/1.1 200 OK"), "{r1}");
    assert_eq!(resolver.reload_count(), 0);

    // 2. Simulate partial/corrupt PEM write during rotation: live server must keep serving previous cert!
    std::fs::write(&cert_file, "-----BEGIN CERTIFICATE-----\nTRUNCATED").unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    let r2 = https_ping(addr, &connector).await.unwrap();
    assert!(
        r2.starts_with("HTTP/1.1 200 OK"),
        "corrupt PEM must not break active TLS listener: {r2}"
    );
    assert_eq!(resolver.reload_count(), 0);

    // 3. Complete certificate rotation on disk (distinct PEM bytes) -> watcher hot-reloads zero-downtime.
    let rotated_cert = format!("# rotated generation 2\n{orig_cert}");
    std::fs::write(&cert_file, rotated_cert).unwrap();
    let mut reloaded = false;
    for _ in 0..30 {
        if resolver.reload_count() >= 1 {
            reloaded = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert!(reloaded, "HotReloadCertResolver did not reload rotated PEM");

    let r3 = https_ping(addr, &connector).await.unwrap();
    assert!(
        r3.starts_with("HTTP/1.1 200 OK"),
        "post-reload HTTPS must succeed seamlessly: {r3}"
    );

    let _ = tx.send(true);
    let _ = h_watch.await;
    let _ = h_rest.await;
}

/// Minimal RFC 4511 LDAP v3 Simple Bind server accepting `uid=alice,ou=users,dc=corp,dc=local`
/// with password `ldap_secret`.
async fn spawn_mock_ldap_server() -> (u16, tokio::sync::watch::Sender<bool>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, mut rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = rx.changed() => break,
                res = listener.accept() => {
                    let Ok((mut stream, _)) = res else { break; };
                    tokio::spawn(async move {
                        let mut buf = [0u8; 512];
                        let Ok(n) = stream.read(&mut buf).await else { return; };
                        let raw = &buf[..n];
                        let ok = raw
                            .windows(b"uid=alice,ou=users,dc=corp,dc=local".len())
                            .any(|w| w == b"uid=alice,ou=users,dc=corp,dc=local")
                            && raw
                                .windows(b"ldap_secret".len())
                                .any(|w| w == b"ldap_secret");
                        let rc = if ok { 0x00u8 } else { 0x31u8 }; // 0=success, 49=invalidCredentials
                        // BER BindResponse: SEQUENCE { messageID=1, [APPLICATION 1] { ENUMERATED rc, "", "" } }
                        let resp = [
                            0x30, 0x0C, 0x02, 0x01, 0x01, 0x61, 0x07, 0x0A, 0x01, rc, 0x04, 0x00,
                            0x04, 0x00,
                        ];
                        let _ = stream.write_all(&resp).await;
                    });
                }
            }
        }
    });
    (port, tx)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ldap_v3_simple_bind_external_auth_integration() {
    let (ldap_port, ldap_tx) = spawn_mock_ldap_server().await;

    let dir = tempdir().unwrap();
    let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    server
        .auth
        .set_external_auth(Some(Arc::new(LdapAuthProvider::new(LdapAuthConfig {
            host: "127.0.0.1".to_string(),
            port: ldap_port,
            bind_dn_template: "uid={username},ou=users,dc=corp,dc=local".to_string(),
            timeout_ms: 3_000,
            ..Default::default()
        }))));

    // 1. Valid LDAP user succeeds even without prior local `CREATE USER`.
    assert!(server.auth.authenticate("alice", "ldap_secret").is_ok());

    // 2. Wrong LDAP password rejected.
    assert!(server.auth.authenticate("alice", "wrong_pw").is_err());

    // 3. Unknown LDAP user rejected.
    assert!(server.auth.authenticate("bob", "ldap_secret").is_err());

    // 4. Local superuser `root` continues to authenticate locally.
    assert!(server.auth.authenticate("root", "root").is_ok());
    assert!(server.auth.authenticate("root", "bad").is_err());

    let _ = ldap_tx.send(true);
}
