//! Pure-Rust TLS 1.2/1.3 & mutual TLS (mTLS) transport configuration for Thrift RPC, REST, and MQTT.
//!
//! Uses `rustls` + `rustls-rustcrypto` (zero C / zero assembly / zero OpenSSL), preserving
//! full cross-compilation compatibility for Windows x64, Linux x64, ARM64, and RISC-V 64.

use std::fs::File;
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// Server-side TLS / mTLS certificate configuration.
#[derive(Debug, Clone)]
pub struct TlsServerConfig {
    /// Path to PEM-encoded server certificate chain.
    pub cert_path: PathBuf,
    /// Path to PEM-encoded server private key (PKCS#8, RSA PKCS#1, or EC SEC1).
    pub key_path: PathBuf,
    /// Optional path to PEM-encoded client CA bundle. When set, mutual TLS (mTLS) is enforced.
    pub client_ca_path: Option<PathBuf>,
}

/// Loads PEM certificates from `path`.
pub fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let f = File::open(path).with_context(|| format!("open TLS cert {}", path.display()))?;
    let mut reader = BufReader::new(f);
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
        .collect::<std::result::Result<Vec<_>, _>>()
        .with_context(|| format!("parse PEM certs from {}", path.display()))?;
    if certs.is_empty() {
        bail!("no PEM certificates found in {}", path.display());
    }
    Ok(certs)
}

/// Loads the first PEM private key from `path`.
pub fn load_private_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
    let f = File::open(path).with_context(|| format!("open TLS key {}", path.display()))?;
    let mut reader = BufReader::new(f);
    let key = rustls_pemfile::private_key(&mut reader)
        .with_context(|| format!("parse PEM private key from {}", path.display()))?;
    key.ok_or_else(|| anyhow::anyhow!("no PEM private key found in {}", path.display()))
}

/// Builds a pure-Rust [`TlsAcceptor`] supporting one-way TLS or strict mutual TLS (mTLS).
pub fn build_tls_acceptor(cfg: &TlsServerConfig) -> Result<TlsAcceptor> {
    let provider = Arc::new(rustls_rustcrypto::provider());
    let certs = load_certs(&cfg.cert_path)?;
    let key = load_private_key(&cfg.key_path)?;

    let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .context("configure TLS protocol versions")?;

    let server_cfg = if let Some(ref ca_path) = cfg.client_ca_path {
        let ca_certs = load_certs(ca_path)?;
        let mut roots = RootCertStore::empty();
        for cert in ca_certs {
            roots
                .add(cert)
                .context("add client CA cert to trust store")?;
        }
        let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
            .build()
            .context("build mTLS client verifier")?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .context("configure mTLS server cert/key")?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .context("configure TLS server cert/key")?
    };

    Ok(TlsAcceptor::from(Arc::new(server_cfg)))
}

/// Builds a pure-Rust [`TlsConnector`] trusting `ca_path` and optionally presenting a client
/// certificate & key for mutual TLS (mTLS).
pub fn build_tls_connector(
    ca_path: &Path,
    client_identity: Option<(&Path, &Path)>,
) -> Result<TlsConnector> {
    let provider = Arc::new(rustls_rustcrypto::provider());
    let ca_certs = load_certs(ca_path)?;
    let mut roots = RootCertStore::empty();
    for cert in ca_certs {
        roots
            .add(cert)
            .context("add CA cert to client trust store")?;
    }

    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .context("configure client TLS protocol versions")?
        .with_root_certificates(roots);

    let client_cfg = if let Some((cert_path, key_path)) = client_identity {
        let certs = load_certs(cert_path)?;
        let key = load_private_key(key_path)?;
        builder
            .with_client_auth_cert(certs, key)
            .context("configure client mTLS identity")?
    } else {
        builder.with_no_client_auth()
    };

    Ok(TlsConnector::from(Arc::new(client_cfg)))
}
