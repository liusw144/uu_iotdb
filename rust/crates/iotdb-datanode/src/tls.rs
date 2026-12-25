//! Rustls TLS 1.2/1.3, mutual TLS (mTLS), and zero-downtime certificate hot-reload transport
//! configuration for Thrift RPC, REST, and MQTT.
//!
//! Uses `rustls` with the built-in `ring` 0.17+ cryptographic provider and `rustls-pki-types` PEM
//! parser (zero OpenSSL, zero deprecated `rustls-pemfile`), preserving full cross-compilation
//! compatibility for Windows x64, Linux x64, ARM64, and RISC-V 64.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use anyhow::{bail, Context, Result};
use parking_lot::{Mutex, RwLock};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::{ClientHello, ResolvesServerCert, WebPkiClientVerifier};
use rustls::sign::CertifiedKey;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use tokio::sync::watch;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tracing::{info, warn};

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
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(path)
        .with_context(|| format!("open TLS cert {}", path.display()))?
        .collect::<std::result::Result<Vec<_>, _>>()
        .with_context(|| format!("parse PEM certs from {}", path.display()))?;
    if certs.is_empty() {
        bail!("no PEM certificates found in {}", path.display());
    }
    Ok(certs)
}

/// Loads the first PEM private key from `path`.
pub fn load_private_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
    PrivateKeyDer::from_pem_file(path)
        .with_context(|| format!("parse PEM private key from {}", path.display()))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CertFileStamp {
    cert_mtime: Option<SystemTime>,
    cert_len: u64,
    key_mtime: Option<SystemTime>,
    key_len: u64,
    cert_bytes_hash: u64,
}

fn read_file_stamp(cert_path: &Path, key_path: &Path) -> Result<CertFileStamp> {
    let cm = std::fs::metadata(cert_path)
        .with_context(|| format!("stat TLS cert {}", cert_path.display()))?;
    let km = std::fs::metadata(key_path)
        .with_context(|| format!("stat TLS key {}", key_path.display()))?;
    let cbytes = std::fs::read(cert_path)
        .with_context(|| format!("read TLS cert {}", cert_path.display()))?;
    // FNV-1a 64-bit fingerprint so rapid same-second cert swaps (common on Windows NTFS) are detected.
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for &b in &cbytes {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    Ok(CertFileStamp {
        cert_mtime: cm.modified().ok(),
        cert_len: cm.len(),
        key_mtime: km.modified().ok(),
        key_len: km.len(),
        cert_bytes_hash: hash,
    })
}

fn load_certified_key(
    provider: &CryptoProvider,
    cert_path: &Path,
    key_path: &Path,
) -> Result<Arc<CertifiedKey>> {
    let certs = load_certs(cert_path)?;
    let key = load_private_key(key_path)?;
    let signing_key = provider
        .key_provider
        .load_private_key(key)
        .context("load TLS signing key")?;
    Ok(Arc::new(CertifiedKey::new(certs, signing_key)))
}

/// Dynamic [`ResolvesServerCert`] implementation supporting zero-downtime TLS certificate
/// rotation without restarting active TCP/HTTPS/Thrift listeners.
///
/// On each TLS handshake (throttled by `poll_interval`) or via [`HotReloadCertResolver::reload_now`]
/// / [`HotReloadCertResolver::spawn_watch_loop`], the resolver checks the on-disk PEM files and
/// atomically swaps the active [`CertifiedKey`]. If an intermediate partial or invalid PEM write is
/// observed mid-rotation, the previous valid certificate stays active without dropping traffic.
pub struct HotReloadCertResolver {
    cert_path: PathBuf,
    key_path: PathBuf,
    provider: Arc<CryptoProvider>,
    current: RwLock<Arc<CertifiedKey>>,
    last_stamp: Mutex<Option<CertFileStamp>>,
    last_check: Mutex<Instant>,
    poll_interval: Duration,
    reload_count: AtomicU64,
}

impl fmt::Debug for HotReloadCertResolver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HotReloadCertResolver")
            .field("cert_path", &self.cert_path)
            .field("key_path", &self.key_path)
            .field("reload_count", &self.reload_count.load(Ordering::Relaxed))
            .finish()
    }
}

impl HotReloadCertResolver {
    pub fn load(
        cert_path: PathBuf,
        key_path: PathBuf,
        provider: Arc<CryptoProvider>,
        poll_interval: Duration,
    ) -> Result<Self> {
        let ck = load_certified_key(&provider, &cert_path, &key_path)?;
        let stamp = read_file_stamp(&cert_path, &key_path).ok();
        Ok(Self {
            cert_path,
            key_path,
            provider,
            current: RwLock::new(ck),
            last_stamp: Mutex::new(stamp),
            last_check: Mutex::new(Instant::now()),
            poll_interval,
            reload_count: AtomicU64::new(0),
        })
    }

    /// Number of successful live certificate reloads performed since initial startup.
    pub fn reload_count(&self) -> u64 {
        self.reload_count.load(Ordering::Relaxed)
    }

    /// Returns the DER bytes of the currently served leaf certificate.
    pub fn current_leaf_cert_der(&self) -> Option<Vec<u8>> {
        self.current
            .read()
            .cert
            .first()
            .map(|c| c.as_ref().to_vec())
    }

    /// Unconditionally reloads PEM cert & key from disk and swaps the active certificate atomically.
    pub fn reload_now(&self) -> Result<()> {
        let next = load_certified_key(&self.provider, &self.cert_path, &self.key_path)?;
        let stamp = read_file_stamp(&self.cert_path, &self.key_path).ok();
        *self.current.write() = next;
        *self.last_stamp.lock() = stamp;
        *self.last_check.lock() = Instant::now();
        let n = self.reload_count.fetch_add(1, Ordering::Relaxed) + 1;
        info!(
            "hot-reloaded TLS server certificate from {} (reload #{n})",
            self.cert_path.display()
        );
        Ok(())
    }

    /// Checks whether the on-disk PEM files changed and reloads atomically if so.
    pub fn reload_if_changed(&self) -> Result<bool> {
        let new_stamp = read_file_stamp(&self.cert_path, &self.key_path)?;
        let changed = {
            let guard = self.last_stamp.lock();
            guard.as_ref() != Some(&new_stamp)
        };
        if !changed {
            return Ok(false);
        }
        let next = load_certified_key(&self.provider, &self.cert_path, &self.key_path)?;
        *self.current.write() = next;
        *self.last_stamp.lock() = Some(new_stamp);
        let n = self.reload_count.fetch_add(1, Ordering::Relaxed) + 1;
        info!(
            "detected on-disk TLS certificate rotation at {} (reload #{n})",
            self.cert_path.display()
        );
        Ok(true)
    }

    /// Spawns a background Tokio watcher task that polls PEM files and hot-reloads on change.
    pub fn spawn_watch_loop(
        self: &Arc<Self>,
        mut shutdown: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let me = Arc::clone(self);
        let period = self.poll_interval.max(Duration::from_millis(50));
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(period);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        if let Err(e) = me.reload_if_changed() {
                            warn!("TLS hot-reload check failed (keeping current cert): {e}");
                        }
                    }
                }
            }
        })
    }
}

impl ResolvesServerCert for HotReloadCertResolver {
    fn resolve(&self, _client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let should_poll = {
            let mut last = self.last_check.lock();
            if last.elapsed() >= self.poll_interval {
                *last = Instant::now();
                true
            } else {
                false
            }
        };
        if should_poll {
            if let Err(e) = self.reload_if_changed() {
                warn!("TLS handshake-time hot-reload failed (keeping previous cert): {e}");
            }
        }
        Some(Arc::clone(&self.current.read()))
    }
}

/// Builds a [`TlsAcceptor`] supporting one-way TLS or strict mutual TLS (mTLS) with
/// automatic zero-downtime certificate hot-reloading.
pub fn build_hot_reload_tls_acceptor(
    cfg: &TlsServerConfig,
    poll_interval: Duration,
) -> Result<(TlsAcceptor, Arc<HotReloadCertResolver>)> {
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let resolver = Arc::new(HotReloadCertResolver::load(
        cfg.cert_path.clone(),
        cfg.key_path.clone(),
        Arc::clone(&provider),
        poll_interval,
    )?);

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
            .with_cert_resolver(Arc::clone(&resolver) as Arc<dyn ResolvesServerCert>)
    } else {
        builder
            .with_no_client_auth()
            .with_cert_resolver(Arc::clone(&resolver) as Arc<dyn ResolvesServerCert>)
    };

    Ok((TlsAcceptor::from(Arc::new(server_cfg)), resolver))
}

/// Builds a [`TlsAcceptor`] supporting one-way TLS or strict mutual TLS (mTLS)
/// backed by [`HotReloadCertResolver`] (5-second background stat interval).
pub fn build_tls_acceptor(cfg: &TlsServerConfig) -> Result<TlsAcceptor> {
    let (acceptor, _resolver) = build_hot_reload_tls_acceptor(cfg, Duration::from_secs(5))?;
    Ok(acceptor)
}

/// Builds a [`TlsConnector`] trusting `ca_path` and optionally presenting a client
/// certificate & key for mutual TLS (mTLS).
pub fn build_tls_connector(
    ca_path: &Path,
    client_identity: Option<(&Path, &Path)>,
) -> Result<TlsConnector> {
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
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
