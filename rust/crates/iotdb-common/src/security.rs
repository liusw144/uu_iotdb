//! Shared pure-Rust cryptographic primitives and internal cluster transport security
//! (CSPRNG session IDs, PBKDF2-HMAC-SHA256 password hashing, constant-time comparisons,
//! and inter-node TLS/mTLS + shared cluster token handshakes).

use std::num::NonZeroU32;

use ring::hmac;
use ring::pbkdf2;
use ring::rand::{SecureRandom, SystemRandom};

use crate::{IoTDBError, Result, TSStatusCode};

/// Standard PBKDF2-HMAC-SHA256 iteration count (OWASP-aligned).
pub const PBKDF2_ITERATIONS: u32 = 100_000;
/// Salt size in bytes for PBKDF2 password hashing.
pub const PBKDF2_SALT_LEN: usize = 16;
/// Derived key size in bytes for PBKDF2-HMAC-SHA256.
pub const PBKDF2_DK_LEN: usize = 32;
/// Stored password hash prefix for PBKDF2-HMAC-SHA256.
pub const PBKDF2_PREFIX: &str = "pbkdf2_sha256$";

/// 4-byte cluster authentication prelude magic (`"IUAT"` = `0x49554154` > 1.2 GiB, never collides
/// with any valid length-prefixed internal RPC frame capped at <= 64 MiB).
pub const CLUSTER_AUTH_MAGIC: [u8; 4] = *b"IUAT";
/// Maximum allowed cluster shared token length in bytes.
pub const MAX_CLUSTER_TOKEN_LEN: usize = 4096;

/// Fills `dest` with cryptographically secure random bytes from the OS CSPRNG.
pub fn random_bytes(dest: &mut [u8]) -> Result<()> {
    let rng = SystemRandom::new();
    rng.fill(dest).map_err(|_| {
        IoTDBError::status(
            TSStatusCode::InternalServerError,
            "OS CSPRNG failed to generate random bytes",
        )
    })
}

/// Generates a cryptographically random positive 64-bit session ID (`1..=i64::MAX`).
pub fn random_session_id() -> i64 {
    let rng = SystemRandom::new();
    let mut buf = [0u8; 8];
    for _ in 0..16 {
        if rng.fill(&mut buf).is_ok() {
            let v = (u64::from_be_bytes(buf) & 0x7FFF_FFFF_FFFF_FFFF) as i64;
            if v > 0 {
                return v;
            }
        }
    }
    // Unreachable in practice unless OS CSPRNG is completely broken.
    1
}

/// Constant-time byte-slice equality check (immune to timing side-channel attacks).
#[inline]
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    std::hint::black_box(diff) == 0
}

/// Encodes `bytes` as lowercase hex.
pub fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

/// Decodes a lowercase or uppercase hex string into bytes.
pub fn hex_decode(s: &str) -> Option<Vec<u8>> {
    if s.len() % 2 != 0 {
        return None;
    }
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for i in (0..bytes.len()).step_by(2) {
        let hi = hex_nibble(bytes[i])?;
        let lo = hex_nibble(bytes[i + 1])?;
        out.push((hi << 4) | lo);
    }
    Some(out)
}

#[inline]
fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Computes a salted PBKDF2-HMAC-SHA256 password hash formatted as:
/// `pbkdf2_sha256$<iterations>$<salt_hex>$<dk_hex>`.
pub fn hash_password_pbkdf2(password: &str) -> String {
    let mut salt = [0u8; PBKDF2_SALT_LEN];
    let _ = random_bytes(&mut salt);
    let mut dk = [0u8; PBKDF2_DK_LEN];
    let iters = NonZeroU32::new(PBKDF2_ITERATIONS).expect("non-zero iterations");
    pbkdf2::derive(
        pbkdf2::PBKDF2_HMAC_SHA256,
        iters,
        &salt,
        password.as_bytes(),
        &mut dk,
    );
    format!(
        "{PBKDF2_PREFIX}{PBKDF2_ITERATIONS}${}${}",
        hex_encode(&salt),
        hex_encode(&dk)
    )
}

/// Verifies `password` against a `pbkdf2_sha256$...` stored hash in constant time.
pub fn verify_password_pbkdf2(password: &str, stored: &str) -> bool {
    let Some(rest) = stored.strip_prefix(PBKDF2_PREFIX) else {
        return false;
    };
    let mut parts = rest.split('$');
    let (Some(iter_str), Some(salt_hex), Some(dk_hex), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    let Ok(iters_u32) = iter_str.parse::<u32>() else {
        return false;
    };
    let Some(iters) = NonZeroU32::new(iters_u32).filter(|v| v.get() >= 10_000) else {
        return false;
    };
    let (Some(salt), Some(dk)) = (hex_decode(salt_hex), hex_decode(dk_hex)) else {
        return false;
    };
    if salt.len() < 8 || dk.len() != PBKDF2_DK_LEN {
        return false;
    }
    pbkdf2::verify(
        pbkdf2::PBKDF2_HMAC_SHA256,
        iters,
        &salt,
        password.as_bytes(),
        &dk,
    )
    .is_ok()
}

/// Computes an ephemeral keyed HMAC-SHA256 tag for in-memory verified-credential caching
/// (never stores plaintext passwords in memory).
pub fn hmac_sha256_tag(key_bytes: &[u8; 32], parts: &[&[u8]]) -> [u8; 32] {
    let key = hmac::Key::new(hmac::HMAC_SHA256, key_bytes);
    let mut ctx = hmac::Context::with_key(&key);
    for (idx, part) in parts.iter().enumerate() {
        if idx > 0 {
            ctx.update(&[0u8]);
        }
        ctx.update(&(part.len() as u32).to_be_bytes());
        ctx.update(part);
    }
    let tag = ctx.sign();
    let mut out = [0u8; 32];
    out.copy_from_slice(tag.as_ref());
    out
}

/// Sets owner-only `0600` file permissions on Unix platforms for sensitive credential snapshots.
pub fn restrict_file_permissions_owner_only(path: &std::path::Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = std::fs::metadata(path) {
            let mut perms = meta.permissions();
            perms.set_mode(0o600);
            let _ = std::fs::set_permissions(path, perms);
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

#[cfg(feature = "net-security")]
pub mod cluster_transport {
    //! Shared TLS/mTLS + shared-token authentication helpers for all 4 internal cluster ports:
    //! ConfigNode Control (10710), ConfigNode Raft (10720), DataNode Internal RPC (10730),
    //! and DataNode IoTConsensus (10760).

    use std::io::{Read, Write};
    use std::path::{Path, PathBuf};
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};

    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
    use rustls::server::WebPkiClientVerifier;
    use rustls::{ClientConfig, RootCertStore, ServerConfig};
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
    use tokio::net::TcpStream as TokioTcpStream;
    use tokio_rustls::{TlsAcceptor, TlsConnector};

    use super::{constant_time_eq, CLUSTER_AUTH_MAGIC, MAX_CLUSTER_TOKEN_LEN};
    use crate::{IoTDBError, Result, TSStatusCode};

    /// PEM file configuration for internal cluster TLS / mutual TLS (mTLS).
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct ClusterTlsFiles {
        /// PEM certificate chain presented by both servers and clients in this node.
        pub cert_path: PathBuf,
        /// PEM private key matching `cert_path`.
        pub key_path: PathBuf,
        /// PEM CA bundle used to verify peer server certificates AND (when mTLS is enabled) client certificates.
        pub ca_path: PathBuf,
        /// Optional override SNI server name used on outbound dials (defaults to endpoint host or `"localhost"`).
        pub server_name: Option<String>,
        /// Enforce mutual TLS (require valid peer client cert signed by `ca_path`). Default `true`.
        pub require_client_auth: bool,
    }

    /// Runtime cluster internal-transport security policy shared across ConfigNode, Raft,
    /// DataNode Internal RPC, and IoTConsensus listeners & clients.
    #[derive(Clone, Default)]
    pub struct ClusterSecurityConfig {
        /// Optional shared cluster token verified via `IUAT` prelude before parsing any internal frame.
        pub cluster_token: Option<Arc<String>>,
        /// Optional TLS/mTLS server acceptor for inbound cluster connections.
        pub tls_acceptor: Option<TlsAcceptor>,
        /// Optional raw `rustls::ClientConfig` (used by both async `TlsConnector` and sync `StreamOwned`).
        pub tls_client_config: Option<Arc<ClientConfig>>,
        /// Optional explicit SNI server name override for outbound TLS connections.
        pub tls_server_name: Option<String>,
        /// Maximum concurrent inbound connections per internal listener (default 1024).
        pub max_connections: usize,
    }

    impl std::fmt::Debug for ClusterSecurityConfig {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("ClusterSecurityConfig")
                .field("has_token", &self.cluster_token.is_some())
                .field("has_tls_acceptor", &self.tls_acceptor.is_some())
                .field("has_tls_client", &self.tls_client_config.is_some())
                .field("tls_server_name", &self.tls_server_name)
                .field("max_connections", &self.max_connections)
                .finish()
        }
    }

    impl ClusterSecurityConfig {
        pub const DEFAULT_MAX_CONNECTIONS: usize = 1024;

        /// Plaintext open cluster security (default for backward-compatible local unit tests).
        pub fn insecure_default() -> Self {
            Self {
                cluster_token: None,
                tls_acceptor: None,
                tls_client_config: None,
                tls_server_name: None,
                max_connections: Self::DEFAULT_MAX_CONNECTIONS,
            }
        }

        /// Builds a cluster security config from optional shared token and/or TLS/mTLS PEM files.
        pub fn build(
            cluster_token: Option<String>,
            tls_files: Option<&ClusterTlsFiles>,
            max_connections: usize,
        ) -> Result<Self> {
            let token = cluster_token
                .map(|t| t.trim().to_string())
                .filter(|t| !t.is_empty());
            if let Some(ref t) = token {
                if t.len() > MAX_CLUSTER_TOKEN_LEN {
                    return Err(IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("cluster_token exceeds {MAX_CLUSTER_TOKEN_LEN} bytes"),
                    ));
                }
            }
            let (tls_acceptor, tls_client_config, tls_server_name) = match tls_files {
                Some(files) => {
                    let (acc, cli) = build_cluster_tls(files)?;
                    (Some(acc), Some(cli), files.server_name.clone())
                }
                None => (None, None, None),
            };
            Ok(Self {
                cluster_token: token.map(Arc::new),
                tls_acceptor,
                tls_client_config,
                tls_server_name,
                max_connections: max_connections.max(1),
            })
        }

        pub fn with_token_only(token: impl Into<String>) -> Self {
            Self::build(Some(token.into()), None, Self::DEFAULT_MAX_CONNECTIONS)
                .expect("valid cluster token")
        }

        pub fn effective_max_connections(&self) -> usize {
            if self.max_connections == 0 {
                Self::DEFAULT_MAX_CONNECTIONS
            } else {
                self.max_connections
            }
        }

        pub fn tls_connector(&self) -> Option<TlsConnector> {
            self.tls_client_config
                .as_ref()
                .map(|cfg| TlsConnector::from(Arc::clone(cfg)))
        }

        pub fn resolve_server_name(&self, endpoint: &str) -> Result<ServerName<'static>> {
            let raw = self.tls_server_name.clone().unwrap_or_else(|| {
                crate::parse_host_port(endpoint)
                    .map(|(h, _)| h)
                    .unwrap_or_else(|_| crate::strip_ipv6_brackets(endpoint).to_string())
            });
            let candidate = if raw.is_empty() || raw == "0.0.0.0" || raw == "::" {
                "localhost".to_string()
            } else {
                raw
            };
            ServerName::try_from(candidate.clone()).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("invalid TLS server name '{candidate}': {e}"),
                )
            })
        }
    }

    fn load_pem_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
        let certs = CertificateDer::pem_file_iter(path)
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("open cluster TLS cert {}: {e}", path.display()),
                )
            })?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("parse cluster TLS cert {}: {e}", path.display()),
                )
            })?;
        if certs.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("no PEM certificates found in {}", path.display()),
            ));
        }
        Ok(certs)
    }

    fn load_pem_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
        PrivateKeyDer::from_pem_file(path).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("parse cluster TLS key {}: {e}", path.display()),
            )
        })
    }

    /// Builds a `(TlsAcceptor, Arc<ClientConfig>)` pair for inter-node TLS/mTLS.
    pub fn build_cluster_tls(files: &ClusterTlsFiles) -> Result<(TlsAcceptor, Arc<ClientConfig>)> {
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let ca_certs = load_pem_certs(&files.ca_path)?;
        let mut roots = RootCertStore::empty();
        for c in ca_certs {
            roots.add(c).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("add cluster CA cert: {e}"),
                )
            })?;
        }
        let roots = Arc::new(roots);

        let srv_certs = load_pem_certs(&files.cert_path)?;
        let srv_key = load_pem_key(&files.key_path)?;
        let srv_builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("cluster TLS server versions: {e}"),
                )
            })?;
        let srv_cfg = if files.require_client_auth {
            let verifier = WebPkiClientVerifier::builder_with_provider(
                Arc::clone(&roots),
                Arc::clone(&provider),
            )
            .build()
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("cluster mTLS client verifier: {e}"),
                )
            })?;
            srv_builder
                .with_client_cert_verifier(verifier)
                .with_single_cert(srv_certs, srv_key)
                .map_err(|e| {
                    IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("cluster mTLS server cert/key: {e}"),
                    )
                })?
        } else {
            srv_builder
                .with_no_client_auth()
                .with_single_cert(srv_certs, srv_key)
                .map_err(|e| {
                    IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("cluster TLS server cert/key: {e}"),
                    )
                })?
        };

        let cli_certs = load_pem_certs(&files.cert_path)?;
        let cli_key = load_pem_key(&files.key_path)?;
        let cli_builder = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("cluster TLS client versions: {e}"),
                )
            })?
            .with_root_certificates(roots);
        let cli_cfg = if files.require_client_auth {
            cli_builder
                .with_client_auth_cert(cli_certs, cli_key)
                .map_err(|e| {
                    IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("cluster mTLS client identity: {e}"),
                    )
                })?
        } else {
            cli_builder.with_no_client_auth()
        };

        Ok((TlsAcceptor::from(Arc::new(srv_cfg)), Arc::new(cli_cfg)))
    }

    /// Unified async stream supporting either plain TCP or server/client TLS.
    pub enum ClusterAsyncStream {
        Plain(TokioTcpStream),
        ServerTls(Box<tokio_rustls::server::TlsStream<TokioTcpStream>>),
        ClientTls(Box<tokio_rustls::client::TlsStream<TokioTcpStream>>),
    }

    impl AsyncRead for ClusterAsyncStream {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            match self.get_mut() {
                ClusterAsyncStream::Plain(s) => Pin::new(s).poll_read(cx, buf),
                ClusterAsyncStream::ServerTls(s) => Pin::new(s).poll_read(cx, buf),
                ClusterAsyncStream::ClientTls(s) => Pin::new(s).poll_read(cx, buf),
            }
        }
    }

    impl AsyncWrite for ClusterAsyncStream {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            match self.get_mut() {
                ClusterAsyncStream::Plain(s) => Pin::new(s).poll_write(cx, buf),
                ClusterAsyncStream::ServerTls(s) => Pin::new(s).poll_write(cx, buf),
                ClusterAsyncStream::ClientTls(s) => Pin::new(s).poll_write(cx, buf),
            }
        }

        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            match self.get_mut() {
                ClusterAsyncStream::Plain(s) => Pin::new(s).poll_flush(cx),
                ClusterAsyncStream::ServerTls(s) => Pin::new(s).poll_flush(cx),
                ClusterAsyncStream::ClientTls(s) => Pin::new(s).poll_flush(cx),
            }
        }

        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            match self.get_mut() {
                ClusterAsyncStream::Plain(s) => Pin::new(s).poll_shutdown(cx),
                ClusterAsyncStream::ServerTls(s) => Pin::new(s).poll_shutdown(cx),
                ClusterAsyncStream::ClientTls(s) => Pin::new(s).poll_shutdown(cx),
            }
        }
    }

    /// Accepts an inbound cluster TCP stream, upgrading to TLS/mTLS if configured.
    pub async fn accept_cluster_stream(
        stream: TokioTcpStream,
        sec: &ClusterSecurityConfig,
    ) -> std::io::Result<ClusterAsyncStream> {
        match &sec.tls_acceptor {
            Some(acc) => {
                let tls = acc.accept(stream).await?;
                Ok(ClusterAsyncStream::ServerTls(Box::new(tls)))
            }
            None => Ok(ClusterAsyncStream::Plain(stream)),
        }
    }

    /// Upgrades an outbound cluster TCP stream to TLS/mTLS if configured.
    pub async fn connect_cluster_stream(
        stream: TokioTcpStream,
        endpoint: &str,
        sec: &ClusterSecurityConfig,
    ) -> Result<ClusterAsyncStream> {
        match sec.tls_connector() {
            Some(conn) => {
                let server_name = sec.resolve_server_name(endpoint)?;
                let tls = conn.connect(server_name, stream).await.map_err(|e| {
                    IoTDBError::status(
                        TSStatusCode::InternalRequestTimeOut,
                        format!("cluster TLS handshake to {endpoint} failed: {e}"),
                    )
                })?;
                Ok(ClusterAsyncStream::ClientTls(Box::new(tls)))
            }
            None => Ok(ClusterAsyncStream::Plain(stream)),
        }
    }

    /// Writes the `IUAT` shared-token prelude asynchronously when `sec.cluster_token` is set.
    pub async fn write_cluster_token_async<S: AsyncWrite + Unpin>(
        stream: &mut S,
        sec: &ClusterSecurityConfig,
    ) -> std::io::Result<()> {
        if let Some(ref token) = sec.cluster_token {
            let bytes = token.as_bytes();
            stream.write_all(&CLUSTER_AUTH_MAGIC).await?;
            stream
                .write_all(&(bytes.len() as u16).to_be_bytes())
                .await?;
            stream.write_all(bytes).await?;
        }
        Ok(())
    }

    /// Reads the first 4 bytes of a framed cluster connection, enforcing the `IUAT` cluster token
    /// prelude when `sec.cluster_token` is set (and rejecting unexpected preludes when unset).
    /// Returns the 4-byte big-endian length header of the first RPC frame.
    pub async fn read_authed_frame_len_async<S: AsyncRead + Unpin>(
        stream: &mut S,
        sec: &ClusterSecurityConfig,
    ) -> std::io::Result<[u8; 4]> {
        let mut head = [0u8; 4];
        stream.read_exact(&mut head).await?;
        if let Some(ref expected) = sec.cluster_token {
            if head != CLUSTER_AUTH_MAGIC {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "missing required cluster authentication token prelude",
                ));
            }
            let mut tlen_buf = [0u8; 2];
            stream.read_exact(&mut tlen_buf).await?;
            let tlen = u16::from_be_bytes(tlen_buf) as usize;
            if tlen == 0 || tlen > MAX_CLUSTER_TOKEN_LEN {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "invalid cluster authentication token length",
                ));
            }
            let mut token_buf = vec![0u8; tlen];
            stream.read_exact(&mut token_buf).await?;
            if !constant_time_eq(&token_buf, expected.as_bytes()) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "invalid cluster authentication token",
                ));
            }
            let mut len_buf = [0u8; 4];
            stream.read_exact(&mut len_buf).await?;
            Ok(len_buf)
        } else {
            if head == CLUSTER_AUTH_MAGIC {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "unexpected cluster authentication token on unauthenticated server",
                ));
            }
            Ok(head)
        }
    }

    /// Synchronous stream wrapper for `TcpRaftTransport` / `TcpIoTTransport`.
    pub enum ClusterSyncStream {
        Plain(std::net::TcpStream),
        Tls(Box<rustls::StreamOwned<rustls::ClientConnection, std::net::TcpStream>>),
    }

    impl Read for ClusterSyncStream {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            match self {
                ClusterSyncStream::Plain(s) => s.read(buf),
                ClusterSyncStream::Tls(s) => s.read(buf),
            }
        }
    }

    impl Write for ClusterSyncStream {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            match self {
                ClusterSyncStream::Plain(s) => s.write(buf),
                ClusterSyncStream::Tls(s) => s.write(buf),
            }
        }

        fn flush(&mut self) -> std::io::Result<()> {
            match self {
                ClusterSyncStream::Plain(s) => s.flush(),
                ClusterSyncStream::Tls(s) => s.flush(),
            }
        }
    }

    /// Wraps a connected synchronous `std::net::TcpStream` with TLS/mTLS + `IUAT` token prelude.
    pub fn wrap_sync_cluster_client(
        stream: std::net::TcpStream,
        endpoint: &str,
        sec: &ClusterSecurityConfig,
    ) -> Result<ClusterSyncStream> {
        let mut wrapped = match &sec.tls_client_config {
            Some(cfg) => {
                let sni = sec.resolve_server_name(endpoint)?;
                let conn = rustls::ClientConnection::new(Arc::clone(cfg), sni).map_err(|e| {
                    IoTDBError::status(
                        TSStatusCode::InternalServerError,
                        format!("create cluster TLS client connection for {endpoint}: {e}"),
                    )
                })?;
                ClusterSyncStream::Tls(Box::new(rustls::StreamOwned::new(conn, stream)))
            }
            None => ClusterSyncStream::Plain(stream),
        };
        if let Some(ref token) = sec.cluster_token {
            let bytes = token.as_bytes();
            wrapped.write_all(&CLUSTER_AUTH_MAGIC).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalRequestTimeOut,
                    format!("write cluster auth magic to {endpoint}: {e}"),
                )
            })?;
            wrapped
                .write_all(&(bytes.len() as u16).to_be_bytes())
                .map_err(|e| {
                    IoTDBError::status(
                        TSStatusCode::InternalRequestTimeOut,
                        format!("write cluster auth len to {endpoint}: {e}"),
                    )
                })?;
            wrapped.write_all(bytes).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalRequestTimeOut,
                    format!("write cluster auth token to {endpoint}: {e}"),
                )
            })?;
        }
        Ok(wrapped)
    }
}
