// Ported from:
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/auth/authorizer/BasicAuthorizer.java
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/auth/entity/PrivilegeType.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/security/TreeAccessCheckContext.java

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use iotdb_common::security::{
    constant_time_eq, hash_password_pbkdf2, hmac_sha256_tag, random_bytes,
    restrict_file_permissions_owner_only, verify_password_pbkdf2, PBKDF2_PREFIX,
};
use iotdb_common::{IoTDBError, PartialPath, Result, TSStatusCode};
use parking_lot::{Mutex, RwLock};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use serde::{Deserialize, Serialize};

pub const SUPER_USER: &str = "root";
pub const DEFAULT_ROOT_PASSWORD: &str = "root";
/// Default minimum password length for newly created or rotated user passwords.
pub const DEFAULT_MIN_PASSWORD_LEN: usize = 6;
/// Consecutive failed logins before exponential lockout backoff activates.
const LOGIN_BACKOFF_THRESHOLD: u32 = 5;
/// Rolling window for consecutive failed login attempts.
const LOGIN_BACKOFF_WINDOW: Duration = Duration::from_secs(60);
/// Maximum exponential login lockout duration.
const LOGIN_BACKOFF_MAX: Duration = Duration::from_secs(30);
/// Maximum in-memory keyed-HMAC verified-credential cache entries.
const MAX_VERIFIED_CACHE_ENTRIES: usize = 4096;
/// RFC 4511 LDAP StartTLS Extended Operation OID.
const LDAP_STARTTLS_OID: &str = "1.3.6.1.4.1.1466.20037";

/// System-wide RBAC privileges.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum SystemPrivilege {
    ManageUser,
    ManageRole,
    ManageDatabase,
    Maintain,
    UseUdf,
    UseTrigger,
    UsePipe,
    UseCq,
    ExtendTemplate,
    Security,
    Audit,
    System,
}

impl SystemPrivilege {
    pub fn as_str(&self) -> &'static str {
        match self {
            SystemPrivilege::ManageUser => "MANAGE_USER",
            SystemPrivilege::ManageRole => "MANAGE_ROLE",
            SystemPrivilege::ManageDatabase => "MANAGE_DATABASE",
            SystemPrivilege::Maintain => "MAINTAIN",
            SystemPrivilege::UseUdf => "USE_UDF",
            SystemPrivilege::UseTrigger => "USE_TRIGGER",
            SystemPrivilege::UsePipe => "USE_PIPE",
            SystemPrivilege::UseCq => "USE_CQ",
            SystemPrivilege::ExtendTemplate => "EXTEND_TEMPLATE",
            SystemPrivilege::Security => "SECURITY",
            SystemPrivilege::Audit => "AUDIT",
            SystemPrivilege::System => "SYSTEM",
        }
    }
}

/// Tree-model path-scoped privileges.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum TreePrivilege {
    ReadData,
    WriteData,
    ReadSchema,
    WriteSchema,
}

/// Table-model relational privileges.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum TablePrivilege {
    Create,
    Drop,
    Alter,
    Select,
    Insert,
    Delete,
}

impl TablePrivilege {
    pub fn as_str(&self) -> &'static str {
        match self {
            TablePrivilege::Create => "CREATE",
            TablePrivilege::Drop => "DROP",
            TablePrivilege::Alter => "ALTER",
            TablePrivilege::Select => "SELECT",
            TablePrivilege::Insert => "INSERT",
            TablePrivilege::Delete => "DELETE",
        }
    }

    pub const ALL: [TablePrivilege; 6] = [
        TablePrivilege::Create,
        TablePrivilege::Drop,
        TablePrivilege::Alter,
        TablePrivilege::Select,
        TablePrivilege::Insert,
        TablePrivilege::Delete,
    ];
}

/// Scope for a table-model privilege grant.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum TableScope {
    Any,
    Database(String),
    Table { database: String, table: String },
}

impl TableScope {
    fn key(&self) -> String {
        match self {
            TableScope::Any => "*".to_string(),
            TableScope::Database(db) => format!("db:{}", db.to_ascii_lowercase()),
            TableScope::Table { database, table } => {
                format!(
                    "tbl:{}.{}",
                    database.to_ascii_lowercase(),
                    table.to_ascii_lowercase()
                )
            }
        }
    }

    pub fn display_label(&self) -> String {
        match self {
            TableScope::Any => "ANY".to_string(),
            TableScope::Database(db) => format!("DATABASE {db}"),
            TableScope::Table { database, table } => format!("TABLE {database}.{table}"),
        }
    }

    fn covers(&self, database: &str, table: Option<&str>) -> bool {
        match self {
            TableScope::Any => true,
            TableScope::Database(db) => db.eq_ignore_ascii_case(database),
            TableScope::Table {
                database: db,
                table: tbl,
            } => {
                db.eq_ignore_ascii_case(database)
                    && table.is_some_and(|t| tbl.eq_ignore_ascii_case(t))
            }
        }
    }
}

/// Collection of privileges held by a User or Role.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrivilegeSet {
    pub system: BTreeSet<SystemPrivilege>,
    /// `path_pattern (e.g. "root.sg.**") -> set of tree privileges`
    pub tree_paths: BTreeMap<String, BTreeSet<TreePrivilege>>,
    /// `scope_key -> (TableScope, set of table privileges)` (JSON-safe string keys)
    pub table_scopes: BTreeMap<String, (TableScope, BTreeSet<TablePrivilege>)>,
}

impl PrivilegeSet {
    fn has_tree(&self, target: &PartialPath, priv_type: TreePrivilege) -> bool {
        for (pattern_str, privs) in &self.tree_paths {
            if !privs.contains(&priv_type) {
                continue;
            }
            if let Ok(pat) = PartialPath::parse(pattern_str) {
                if pat.match_full_path(target) {
                    return true;
                }
            }
        }
        false
    }

    fn has_table(&self, database: &str, table: Option<&str>, priv_type: TablePrivilege) -> bool {
        for (scope, privs) in self.table_scopes.values() {
            if privs.contains(&priv_type) && scope.covers(database, table) {
                return true;
            }
        }
        false
    }
    fn has_any_table_in_db(&self, database: &str) -> bool {
        self.table_scopes.values().any(|(scope, privs)| {
            !privs.is_empty()
                && match scope {
                    TableScope::Any => true,
                    TableScope::Database(db) => db.eq_ignore_ascii_case(database),
                    TableScope::Table { database: db, .. } => db.eq_ignore_ascii_case(database),
                }
        })
    }

    fn has_any_table_on(&self, database: &str, table: &str) -> bool {
        self.table_scopes
            .values()
            .any(|(scope, privs)| !privs.is_empty() && scope.covers(database, Some(table)))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserRecord {
    pub name: String,
    /// Password digest: salted PBKDF2-HMAC-SHA256 (`pbkdf2_sha256$...`) or legacy 32-char MD5 hex
    /// (transparently upgraded to PBKDF2-HMAC-SHA256 on successful authentication).
    pub password_hash: String,
    pub roles: BTreeSet<String>,
    pub privileges: PrivilegeSet,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoleRecord {
    pub name: String,
    pub privileges: PrivilegeSet,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct AuthState {
    users: BTreeMap<String, UserRecord>,
    roles: BTreeMap<String, RoleRecord>,
}

/// Pluggable external enterprise authentication backend (e.g. LDAP / Active Directory / OIDC).
pub trait ExternalAuthProvider: Send + Sync {
    fn provider_name(&self) -> &'static str;
    fn authenticate(&self, username: &str, password: &str) -> Result<()>;
}

/// Configuration for [`LdapAuthProvider`] performing RFC 4511 LDAP v3 Simple Bind
/// over plain TCP, LDAPS (`use_tls = true`), or RFC 4511 StartTLS (`start_tls = true`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LdapAuthConfig {
    pub host: String,
    pub port: u16,
    /// Distinguished Name template containing `{username}`, e.g. `"uid={username},ou=users,dc=example,dc=com"`.
    pub bind_dn_template: String,
    pub timeout_ms: u64,
    /// Connect immediately over TLS (LDAPS, typically port 636).
    #[serde(default)]
    pub use_tls: bool,
    /// Upgrade a plaintext LDAP connection via RFC 4511 StartTLS (`1.3.6.1.4.1.1466.20037`).
    #[serde(default)]
    pub start_tls: bool,
    /// PEM CA bundle used to verify the LDAP server certificate when `use_tls` or `start_tls` is enabled.
    #[serde(default)]
    pub ca_cert_path: Option<PathBuf>,
}

impl Default for LdapAuthConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 389,
            bind_dn_template: "uid={username},ou=users,dc=iotdb,dc=local".to_string(),
            timeout_ms: 5_000,
            use_tls: false,
            start_tls: false,
            ca_cert_path: None,
        }
    }
}

/// Zero-dependency pure-Rust RFC 4511 LDAP v3 Simple Bind external authenticator
/// supporting LDAPS and StartTLS via `rustls`.
pub struct LdapAuthProvider {
    config: LdapAuthConfig,
}

impl LdapAuthProvider {
    pub fn new(config: LdapAuthConfig) -> Self {
        Self { config }
    }

    pub fn config(&self) -> &LdapAuthConfig {
        &self.config
    }

    /// Encodes an RFC 4511 LDAP v3 `BindRequest` (`messageID = 1`, `version = 3`, simple bind).
    pub fn encode_simple_bind_request(dn: &str, password: &str) -> Vec<u8> {
        Self::encode_simple_bind_request_with_id(1, dn, password)
    }

    /// Encodes an RFC 4511 LDAP v3 `BindRequest` with an explicit `messageID`.
    pub fn encode_simple_bind_request_with_id(msg_id: u8, dn: &str, password: &str) -> Vec<u8> {
        let mut bind_body = Vec::new();
        // version INTEGER 3
        bind_body.extend_from_slice(&[0x02, 0x01, 0x03]);
        // name OCTET STRING (DN)
        encode_ber_tlv(0x04, dn.as_bytes(), &mut bind_body);
        // authentication [0] IMPLICIT OCTET STRING (simple password)
        encode_ber_tlv(0x80, password.as_bytes(), &mut bind_body);

        let mut msg_body = Vec::new();
        // messageID INTEGER
        msg_body.extend_from_slice(&[0x02, 0x01, msg_id]);
        // protocolOp [APPLICATION 0] SEQUENCE (BindRequest = 0x60)
        encode_ber_tlv(0x60, &bind_body, &mut msg_body);

        let mut out = Vec::new();
        encode_ber_tlv(0x30, &msg_body, &mut out);
        out
    }

    /// Encodes an RFC 4511 `ExtendedRequest` (`0x77`) initiating StartTLS (`1.3.6.1.4.1.1466.20037`).
    pub fn encode_starttls_request(msg_id: u8) -> Vec<u8> {
        let mut ext_body = Vec::new();
        // requestName [0] LDAPOID
        encode_ber_tlv(0x80, LDAP_STARTTLS_OID.as_bytes(), &mut ext_body);
        let mut msg_body = Vec::new();
        msg_body.extend_from_slice(&[0x02, 0x01, msg_id]);
        encode_ber_tlv(0x77, &ext_body, &mut msg_body);
        let mut out = Vec::new();
        encode_ber_tlv(0x30, &msg_body, &mut out);
        out
    }

    /// Parses an RFC 4511 `ExtendedResponse` (`0x78`) and returns its `resultCode`.
    pub fn decode_extended_response_code(resp: &[u8]) -> Result<u8> {
        let (tag, msg_body, _) = decode_ber_tlv(resp)?;
        if tag != 0x30 {
            return Err(IoTDBError::status(
                TSStatusCode::WrongLoginPassword,
                format!("unexpected LDAP StartTLS outer BER tag 0x{tag:02x}"),
            ));
        }
        let (_, _, rest) = decode_ber_tlv(msg_body)?;
        let (op_tag, op_body, _) = decode_ber_tlv(rest)?;
        if op_tag != 0x78 {
            return Err(IoTDBError::status(
                TSStatusCode::WrongLoginPassword,
                format!("unexpected LDAP ExtendedResponse tag 0x{op_tag:02x}"),
            ));
        }
        let (rc_tag, rc_val, _) = decode_ber_tlv(op_body)?;
        if rc_tag != 0x0A || rc_val.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::WrongLoginPassword,
                "malformed LDAP resultCode in ExtendedResponse",
            ));
        }
        Ok(rc_val[0])
    }

    /// Parses an RFC 4511 `BindResponse` (`0x30 -> [messageID, 0x61 -> [ENUMERATED resultCode, ...]]`)
    /// and returns the LDAP `resultCode` (`0` = `success`, `49` = `invalidCredentials`).
    pub fn decode_bind_response_code(resp: &[u8]) -> Result<u8> {
        let (tag, msg_body, _) = decode_ber_tlv(resp)?;
        if tag != 0x30 {
            return Err(IoTDBError::status(
                TSStatusCode::WrongLoginPassword,
                format!("unexpected LDAP outer BER tag 0x{tag:02x}"),
            ));
        }
        // Skip messageID
        let (_, _, rest) = decode_ber_tlv(msg_body)?;
        // Read BindResponse (0x61)
        let (op_tag, op_body, _) = decode_ber_tlv(rest)?;
        if op_tag != 0x61 {
            return Err(IoTDBError::status(
                TSStatusCode::WrongLoginPassword,
                format!("unexpected LDAP BindResponse tag 0x{op_tag:02x}"),
            ));
        }
        // First field inside BindResponse is ENUMERATED (0x0A) resultCode
        let (rc_tag, rc_val, _) = decode_ber_tlv(op_body)?;
        if rc_tag != 0x0A || rc_val.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::WrongLoginPassword,
                "malformed LDAP resultCode in BindResponse",
            ));
        }
        Ok(rc_val[0])
    }

    fn build_tls_client_connection(&self) -> Result<ClientConnection> {
        let ca_path = self.config.ca_cert_path.as_ref().ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::WrongLoginPassword,
                "LDAP TLS/StartTLS requires ca_cert_path to verify the LDAP server certificate",
            )
        })?;
        let ca_certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(ca_path)
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::WrongLoginPassword,
                    format!("open LDAP CA cert {}: {e}", ca_path.display()),
                )
            })?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::WrongLoginPassword,
                    format!("parse LDAP CA cert {}: {e}", ca_path.display()),
                )
            })?;
        if ca_certs.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::WrongLoginPassword,
                format!("no PEM certificates found in LDAP CA {}", ca_path.display()),
            ));
        }
        let mut roots = RootCertStore::empty();
        for cert in ca_certs {
            roots.add(cert).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::WrongLoginPassword,
                    format!("add LDAP CA cert to root store: {e}"),
                )
            })?;
        }
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let cfg = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::WrongLoginPassword,
                    format!("LDAP TLS protocol config failed: {e}"),
                )
            })?
            .with_root_certificates(roots)
            .with_no_client_auth();
        let sni_host = iotdb_common::strip_ipv6_brackets(&self.config.host).to_string();
        let server_name = ServerName::try_from(sni_host.clone()).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::WrongLoginPassword,
                format!("invalid LDAP TLS server name '{sni_host}': {e}"),
            )
        })?;
        ClientConnection::new(Arc::new(cfg), server_name).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::WrongLoginPassword,
                format!("LDAP TLS client connection init failed: {e}"),
            )
        })
    }
}

impl ExternalAuthProvider for LdapAuthProvider {
    fn provider_name(&self) -> &'static str {
        if self.config.use_tls {
            "LDAPS"
        } else if self.config.start_tls {
            "LDAP+StartTLS"
        } else {
            "LDAP"
        }
    }

    fn authenticate(&self, username: &str, password: &str) -> Result<()> {
        if username.trim().is_empty() || password.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::WrongLoginPassword,
                "LDAP simple bind rejects empty username or password",
            ));
        }
        let escaped_user = escape_ldap_dn_value(username);
        let dn = self
            .config
            .bind_dn_template
            .replace("{username}", &escaped_user);
        let timeout = Duration::from_millis(self.config.timeout_ms.max(200));
        let addr_str = format!("{}:{}", self.config.host, self.config.port);
        let addr = addr_str
            .to_socket_addrs()
            .ok()
            .and_then(|mut it| it.next())
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::WrongLoginPassword,
                    format!("cannot resolve LDAP server address '{addr_str}'"),
                )
            })?;
        let mut stream = TcpStream::connect_timeout(&addr, timeout).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::WrongLoginPassword,
                format!("LDAP connect to {addr_str} failed: {e}"),
            )
        })?;
        let _ = stream.set_read_timeout(Some(timeout));
        let _ = stream.set_write_timeout(Some(timeout));

        let code = if self.config.use_tls {
            let conn = self.build_tls_client_connection()?;
            let mut tls_stream = StreamOwned::new(conn, stream);
            let req = Self::encode_simple_bind_request(&dn, password);
            tls_stream.write_all(&req).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::WrongLoginPassword,
                    format!("LDAPS write BindRequest failed: {e}"),
                )
            })?;
            tls_stream.flush().map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::WrongLoginPassword,
                    format!("LDAPS flush BindRequest failed: {e}"),
                )
            })?;
            let frame = read_ldap_ber_frame(&mut tls_stream)?;
            Self::decode_bind_response_code(&frame)?
        } else if self.config.start_tls {
            let start_req = Self::encode_starttls_request(1);
            stream.write_all(&start_req).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::WrongLoginPassword,
                    format!("LDAP write StartTLS request failed: {e}"),
                )
            })?;
            let ext_frame = read_ldap_ber_frame(&mut stream)?;
            let ext_rc = Self::decode_extended_response_code(&ext_frame)?;
            if ext_rc != 0 {
                return Err(IoTDBError::status(
                    TSStatusCode::WrongLoginPassword,
                    format!("LDAP StartTLS rejected by server (resultCode={ext_rc})"),
                ));
            }
            let conn = self.build_tls_client_connection()?;
            let mut tls_stream = StreamOwned::new(conn, stream);
            let req = Self::encode_simple_bind_request_with_id(2, &dn, password);
            tls_stream.write_all(&req).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::WrongLoginPassword,
                    format!("LDAP StartTLS write BindRequest failed: {e}"),
                )
            })?;
            tls_stream.flush().map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::WrongLoginPassword,
                    format!("LDAP StartTLS flush BindRequest failed: {e}"),
                )
            })?;
            let frame = read_ldap_ber_frame(&mut tls_stream)?;
            Self::decode_bind_response_code(&frame)?
        } else {
            let req = Self::encode_simple_bind_request(&dn, password);
            stream.write_all(&req).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::WrongLoginPassword,
                    format!("LDAP write BindRequest failed: {e}"),
                )
            })?;
            let frame = read_ldap_ber_frame(&mut stream)?;
            Self::decode_bind_response_code(&frame)?
        };
        if code == 0 {
            Ok(())
        } else {
            Err(IoTDBError::status(
                TSStatusCode::WrongLoginPassword,
                format!("LDAP authentication failed for user '{username}' (resultCode={code})"),
            ))
        }
    }
}

/// Escapes an attribute value for safe insertion into an RFC 4514 Distinguished Name (DN),
/// preventing LDAP DN injection (`alice,ou=admins` -> `alice\,ou\=admins`).
pub fn escape_ldap_dn_value(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 8);
    let chars: Vec<char> = raw.chars().collect();
    for (i, &c) in chars.iter().enumerate() {
        let is_leading_special = i == 0 && (c == ' ' || c == '#');
        let is_trailing_space = i + 1 == chars.len() && c == ' ';
        if is_leading_special
            || is_trailing_space
            || matches!(c, ',' | '+' | '"' | '\\' | '<' | '>' | ';' | '=')
        {
            out.push('\\');
            out.push(c);
        } else if c == '\0' {
            out.push_str("\\00");
        } else {
            out.push(c);
        }
    }
    out
}

fn read_ldap_ber_frame<R: Read>(stream: &mut R) -> Result<Vec<u8>> {
    let mut head = [0u8; 2];
    stream.read_exact(&mut head).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::WrongLoginPassword,
            format!("LDAP read BindResponse header failed: {e}"),
        )
    })?;
    let mut frame = vec![head[0], head[1]];
    let body_len = if (head[1] & 0x80) == 0 {
        head[1] as usize
    } else {
        let n_octets = (head[1] & 0x7F) as usize;
        if n_octets == 0 || n_octets > 4 {
            return Err(IoTDBError::status(
                TSStatusCode::WrongLoginPassword,
                "invalid LDAP BindResponse BER length octets",
            ));
        }
        let mut len_bytes = vec![0u8; n_octets];
        stream.read_exact(&mut len_bytes).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::WrongLoginPassword,
                format!("LDAP read BindResponse length failed: {e}"),
            )
        })?;
        let mut l = 0usize;
        for &b in &len_bytes {
            l = (l << 8) | (b as usize);
        }
        frame.extend_from_slice(&len_bytes);
        l
    };
    if body_len > 64 * 1024 {
        return Err(IoTDBError::status(
            TSStatusCode::WrongLoginPassword,
            format!("LDAP BindResponse too large ({body_len} bytes)"),
        ));
    }
    let start = frame.len();
    frame.resize(start + body_len, 0);
    stream.read_exact(&mut frame[start..]).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::WrongLoginPassword,
            format!("LDAP read BindResponse body failed: {e}"),
        )
    })?;
    Ok(frame)
}

fn encode_ber_tlv(tag: u8, value: &[u8], out: &mut Vec<u8>) {
    out.push(tag);
    let len = value.len();
    if len < 0x80 {
        out.push(len as u8);
    } else if len <= 0xFF {
        out.push(0x81);
        out.push(len as u8);
    } else if len <= 0xFFFF {
        out.push(0x82);
        out.push((len >> 8) as u8);
        out.push((len & 0xFF) as u8);
    } else {
        let b = (len as u32).to_be_bytes();
        out.push(0x84);
        out.extend_from_slice(&b);
    }
    out.extend_from_slice(value);
}

fn decode_ber_tlv(input: &[u8]) -> Result<(u8, &[u8], &[u8])> {
    if input.len() < 2 {
        return Err(IoTDBError::status(
            TSStatusCode::WrongLoginPassword,
            "truncated LDAP BER frame",
        ));
    }
    let tag = input[0];
    let len_byte = input[1];
    let (len, hdr_len) = if (len_byte & 0x80) == 0 {
        (len_byte as usize, 2usize)
    } else {
        let num_octets = (len_byte & 0x7F) as usize;
        if num_octets == 0 || num_octets > 4 || input.len() < 2 + num_octets {
            return Err(IoTDBError::status(
                TSStatusCode::WrongLoginPassword,
                "invalid LDAP BER length",
            ));
        }
        let mut l = 0usize;
        for &b in &input[2..2 + num_octets] {
            l = (l << 8) | (b as usize);
        }
        (l, 2 + num_octets)
    };
    if input.len() < hdr_len + len {
        return Err(IoTDBError::status(
            TSStatusCode::WrongLoginPassword,
            "truncated LDAP BER payload",
        ));
    }
    Ok((tag, &input[hdr_len..hdr_len + len], &input[hdr_len + len..]))
}

#[derive(Debug, Clone)]
struct FailedLoginState {
    consecutive_failures: u32,
    last_failure: Instant,
    locked_until: Option<Instant>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PasswordVerifyOutcome {
    MatchedCurrent,
    MatchedLegacyMd5,
    Mismatch,
}

fn verify_stored_password(password: &str, stored_hash: &str) -> PasswordVerifyOutcome {
    if stored_hash.is_empty() {
        return PasswordVerifyOutcome::Mismatch;
    }
    if stored_hash.starts_with(PBKDF2_PREFIX) {
        if verify_password_pbkdf2(password, stored_hash) {
            PasswordVerifyOutcome::MatchedCurrent
        } else {
            PasswordVerifyOutcome::Mismatch
        }
    } else {
        // Legacy 32-char unsalted MD5 hex (Java IoTDB migration compatibility), checked in
        // constant time and transparently upgraded to PBKDF2-HMAC-SHA256 upon login.
        let computed = md5_hex(password.as_bytes());
        if constant_time_eq(stored_hash.as_bytes(), computed.as_bytes()) {
            PasswordVerifyOutcome::MatchedLegacyMd5
        } else {
            PasswordVerifyOutcome::Mismatch
        }
    }
}

type UserRevocationHook = Arc<dyn Fn(&str, Option<i64>) + Send + Sync>;

/// Thread-safe RBAC Authorizer for both Tree-Model and Table-Model IoTDB 2.0.12.
pub struct Authorizer {
    snapshot_path: Option<PathBuf>,
    state: RwLock<AuthState>,
    external_auth: RwLock<Option<Arc<dyn ExternalAuthProvider>>>,
    min_password_len: AtomicUsize,
    failed_logins: Mutex<HashMap<String, FailedLoginState>>,
    verified_cache_key: [u8; 32],
    verified_cache: Mutex<HashMap<String, [u8; 32]>>,
    on_user_revoked: RwLock<Option<UserRevocationHook>>,
}

impl Default for Authorizer {
    fn default() -> Self {
        Self::new_in_memory()
    }
}

impl Authorizer {
    fn new_cache_key() -> [u8; 32] {
        let mut key = [0u8; 32];
        let _ = random_bytes(&mut key);
        key
    }

    pub fn new_in_memory() -> Self {
        let mut state = AuthState::default();
        ensure_root_user(&mut state);
        Self {
            snapshot_path: None,
            state: RwLock::new(state),
            external_auth: RwLock::new(None),
            min_password_len: AtomicUsize::new(DEFAULT_MIN_PASSWORD_LEN),
            failed_logins: Mutex::new(HashMap::new()),
            verified_cache_key: Self::new_cache_key(),
            verified_cache: Mutex::new(HashMap::new()),
            on_user_revoked: RwLock::new(None),
        }
    }

    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        let dir = dir.as_ref();
        fs::create_dir_all(dir).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::AuthIoException,
                format!("mkdir auth dir: {e}"),
            )
        })?;
        let snap = dir.join("auth.snapshot");
        let mut state = if snap.exists() {
            let bytes = fs::read(&snap).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::AuthIoException,
                    format!("read auth snap: {e}"),
                )
            })?;
            serde_json::from_slice(&bytes).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InitAuthError,
                    format!("decode auth snap: {e}"),
                )
            })?
        } else {
            AuthState::default()
        };
        ensure_root_user(&mut state);
        Ok(Self {
            snapshot_path: Some(snap),
            state: RwLock::new(state),
            external_auth: RwLock::new(None),
            min_password_len: AtomicUsize::new(DEFAULT_MIN_PASSWORD_LEN),
            failed_logins: Mutex::new(HashMap::new()),
            verified_cache_key: Self::new_cache_key(),
            verified_cache: Mutex::new(HashMap::new()),
            on_user_revoked: RwLock::new(None),
        })
    }

    /// Configures minimum password length enforced by `create_user` and `alter_user_password`.
    pub fn set_min_password_len(&self, min_len: usize) {
        self.min_password_len
            .store(min_len.max(4), Ordering::Relaxed);
    }

    /// Registers a hook invoked whenever a user is dropped or their password is rotated so active
    /// sessions and query cursors can be revoked immediately.
    pub fn set_user_revocation_hook(&self, hook: Option<UserRevocationHook>) {
        *self.on_user_revoked.write() = hook;
    }

    fn notify_user_revoked(&self, username: &str, preserve_session_id: Option<i64>) {
        self.verified_cache.lock().remove(username);
        if let Some(hook) = self.on_user_revoked.read().clone() {
            hook(username, preserve_session_id);
        }
    }

    /// Configures an optional external enterprise authentication provider (e.g. [`LdapAuthProvider`]).
    /// Local superuser `root` always authenticates against the local credential store.
    pub fn set_external_auth(&self, provider: Option<Arc<dyn ExternalAuthProvider>>) {
        *self.external_auth.write() = provider;
    }

    fn persist_locked(&self, state: &AuthState) -> Result<()> {
        let Some(ref snap) = self.snapshot_path else {
            return Ok(());
        };
        let bytes = serde_json::to_vec(state).map_err(|e| {
            IoTDBError::status(TSStatusCode::AuthIoException, format!("encode auth: {e}"))
        })?;
        iotdb_common::atomic_write_synced(snap, &bytes).map_err(|e| {
            IoTDBError::status(TSStatusCode::AuthIoException, format!("persist auth: {e}"))
        })?;
        restrict_file_permissions_owner_only(snap);
        Ok(())
    }

    fn check_login_backoff(&self, username: &str) -> Result<()> {
        let now = Instant::now();
        let mut map = self.failed_logins.lock();
        if let Some(st) = map.get(username) {
            if let Some(until) = st.locked_until {
                if now < until {
                    let wait_ms = until.duration_since(now).as_millis().max(1);
                    return Err(IoTDBError::status(
                        TSStatusCode::WrongLoginPassword,
                        format!(
                            "Too many failed login attempts for user '{username}'; retry after {wait_ms}ms"
                        ),
                    ));
                }
            }
            if now.duration_since(st.last_failure) > LOGIN_BACKOFF_WINDOW {
                map.remove(username);
            }
        }
        Ok(())
    }

    fn record_login_failure(&self, username: &str) {
        let now = Instant::now();
        let mut map = self.failed_logins.lock();
        if map.len() > 8192 {
            map.retain(|_, v| now.duration_since(v.last_failure) <= LOGIN_BACKOFF_WINDOW);
        }
        let st = map
            .entry(username.to_string())
            .or_insert_with(|| FailedLoginState {
                consecutive_failures: 0,
                last_failure: now,
                locked_until: None,
            });
        if now.duration_since(st.last_failure) > LOGIN_BACKOFF_WINDOW {
            st.consecutive_failures = 0;
            st.locked_until = None;
        }
        st.consecutive_failures = st.consecutive_failures.saturating_add(1);
        st.last_failure = now;
        if st.consecutive_failures >= LOGIN_BACKOFF_THRESHOLD {
            let exp = (st.consecutive_failures - LOGIN_BACKOFF_THRESHOLD).min(5);
            let delay = Duration::from_secs(1u64 << exp).min(LOGIN_BACKOFF_MAX);
            st.locked_until = Some(now + delay);
        }
    }

    fn clear_login_failures(&self, username: &str) {
        self.failed_logins.lock().remove(username);
    }

    fn check_verified_cache(&self, username: &str, stored_hash: &str, password: &str) -> bool {
        let candidate = hmac_sha256_tag(
            &self.verified_cache_key,
            &[
                username.as_bytes(),
                stored_hash.as_bytes(),
                password.as_bytes(),
            ],
        );
        let cache = self.verified_cache.lock();
        cache
            .get(username)
            .is_some_and(|cached| constant_time_eq(cached, &candidate))
    }

    fn put_verified_cache(&self, username: &str, stored_hash: &str, password: &str) {
        let tag = hmac_sha256_tag(
            &self.verified_cache_key,
            &[
                username.as_bytes(),
                stored_hash.as_bytes(),
                password.as_bytes(),
            ],
        );
        let mut cache = self.verified_cache.lock();
        if cache.len() >= MAX_VERIFIED_CACHE_ENTRIES && !cache.contains_key(username) {
            cache.clear();
        }
        cache.insert(username.to_string(), tag);
    }

    fn verify_local_user_password(&self, username: &str, password: &str) -> Result<bool> {
        let stored_hash = {
            let guard = self.state.read();
            let user = guard.users.get(username).ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::UserNotExist,
                    format!("User '{username}' does not exist"),
                )
            })?;
            user.password_hash.clone()
        };
        if stored_hash.starts_with(PBKDF2_PREFIX)
            && self.check_verified_cache(username, &stored_hash, password)
        {
            return Ok(true);
        }
        match verify_stored_password(password, &stored_hash) {
            PasswordVerifyOutcome::MatchedCurrent => {
                self.put_verified_cache(username, &stored_hash, password);
                Ok(true)
            }
            PasswordVerifyOutcome::MatchedLegacyMd5 => {
                // Transparently upgrade legacy unsalted MD5 hash to salted PBKDF2-HMAC-SHA256.
                let upgraded = hash_password_pbkdf2(password);
                {
                    let mut guard = self.state.write();
                    if let Some(u) = guard.users.get_mut(username) {
                        if u.password_hash == stored_hash {
                            u.password_hash = upgraded.clone();
                            let _ = self.persist_locked(&guard);
                        }
                    }
                }
                self.put_verified_cache(username, &upgraded, password);
                Ok(true)
            }
            PasswordVerifyOutcome::Mismatch => Ok(false),
        }
    }

    /// Async wrapper offloading PBKDF2/LDAP verification to `spawn_blocking` so Tokio worker
    /// threads are never blocked during authentication.
    pub async fn authenticate_async(
        self: &Arc<Self>,
        username: String,
        password: String,
    ) -> Result<()> {
        let me = Arc::clone(self);
        tokio::task::spawn_blocking(move || me.authenticate(&username, &password))
            .await
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("auth task join error: {e}"),
                )
            })?
    }

    /// Authenticates `username` with plaintext `password` (delegating non-root users to the
    /// configured [`ExternalAuthProvider`] when enabled, with local RBAC fallback).
    pub fn authenticate(&self, username: &str, password: &str) -> Result<()> {
        self.check_login_backoff(username)?;
        if username != SUPER_USER {
            if let Some(ext) = self.external_auth.read().clone() {
                match ext.authenticate(username, password) {
                    Ok(()) => {
                        self.clear_login_failures(username);
                        let exists = self.state.read().users.contains_key(username);
                        if !exists {
                            let mut guard = self.state.write();
                            guard
                                .users
                                .entry(username.to_string())
                                .or_insert_with(|| UserRecord {
                                    name: username.to_string(),
                                    password_hash: String::new(),
                                    roles: BTreeSet::new(),
                                    privileges: PrivilegeSet::default(),
                                });
                            let _ = self.persist_locked(&guard);
                        }
                        return Ok(());
                    }
                    Err(ext_err) => {
                        // Fall back to locally created RBAC user if one exists with a local password hash.
                        if let Ok(true) = self.verify_local_user_password(username, password) {
                            self.clear_login_failures(username);
                            return Ok(());
                        }
                        self.record_login_failure(username);
                        return Err(ext_err);
                    }
                }
            }
        }
        match self.verify_local_user_password(username, password) {
            Ok(true) => {
                self.clear_login_failures(username);
                Ok(())
            }
            Ok(false) => {
                self.record_login_failure(username);
                Err(IoTDBError::status(
                    TSStatusCode::WrongLoginPassword,
                    format!("Authentication failed for user '{username}'"),
                ))
            }
            Err(e) => {
                self.record_login_failure(username);
                Err(e)
            }
        }
    }

    fn validate_password_policy(&self, password: &str) -> Result<()> {
        let min_len = self.min_password_len.load(Ordering::Relaxed);
        if password.len() < min_len || password.trim().is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalPassword,
                format!("password length must be at least {min_len} non-whitespace characters"),
            ));
        }
        Ok(())
    }

    pub fn create_user(&self, username: &str, password: &str) -> Result<()> {
        self.validate_password_policy(password)?;
        let hash = hash_password_pbkdf2(password);
        let mut guard = self.state.write();
        if guard.users.contains_key(username) {
            return Err(IoTDBError::status(
                TSStatusCode::UserAlreadyExist,
                format!("User '{username}' already exists"),
            ));
        }
        guard.users.insert(
            username.to_string(),
            UserRecord {
                name: username.to_string(),
                password_hash: hash,
                roles: BTreeSet::new(),
                privileges: PrivilegeSet::default(),
            },
        );
        self.verified_cache.lock().remove(username);
        self.persist_locked(&guard)
    }

    pub fn drop_user(&self, username: &str) -> Result<()> {
        if username == SUPER_USER {
            return Err(IoTDBError::status(
                TSStatusCode::NoPermission,
                "cannot drop superuser 'root'",
            ));
        }
        let mut guard = self.state.write();
        if guard.users.remove(username).is_none() {
            return Err(IoTDBError::status(
                TSStatusCode::UserNotExist,
                format!("User '{username}' does not exist"),
            ));
        }
        let res = self.persist_locked(&guard);
        drop(guard);
        self.notify_user_revoked(username, None);
        res
    }

    pub fn alter_user_password(&self, username: &str, new_password: &str) -> Result<()> {
        self.alter_user_password_preserving_session(username, new_password, None)
    }

    pub fn alter_user_password_preserving_session(
        &self,
        username: &str,
        new_password: &str,
        preserve_session_id: Option<i64>,
    ) -> Result<()> {
        self.validate_password_policy(new_password)?;
        let hash = hash_password_pbkdf2(new_password);
        let mut guard = self.state.write();
        let user = guard.users.get_mut(username).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UserNotExist,
                format!("User '{username}' does not exist"),
            )
        })?;
        user.password_hash = hash;
        let res = self.persist_locked(&guard);
        drop(guard);
        self.notify_user_revoked(username, preserve_session_id);
        res
    }

    pub fn create_role(&self, role_name: &str) -> Result<()> {
        let mut guard = self.state.write();
        if guard.roles.contains_key(role_name) {
            return Err(IoTDBError::status(
                TSStatusCode::RoleAlreadyExist,
                format!("Role '{role_name}' already exists"),
            ));
        }
        guard.roles.insert(
            role_name.to_string(),
            RoleRecord {
                name: role_name.to_string(),
                privileges: PrivilegeSet::default(),
            },
        );
        self.persist_locked(&guard)
    }

    pub fn drop_role(&self, role_name: &str) -> Result<()> {
        let mut guard = self.state.write();
        if guard.roles.remove(role_name).is_none() {
            return Err(IoTDBError::status(
                TSStatusCode::RoleNotExist,
                format!("Role '{role_name}' does not exist"),
            ));
        }
        for u in guard.users.values_mut() {
            u.roles.remove(role_name);
        }
        self.persist_locked(&guard)
    }

    pub fn grant_role_to_user(&self, role_name: &str, username: &str) -> Result<()> {
        let mut guard = self.state.write();
        if !guard.roles.contains_key(role_name) {
            return Err(IoTDBError::status(
                TSStatusCode::RoleNotExist,
                format!("Role '{role_name}' does not exist"),
            ));
        }
        let user = guard.users.get_mut(username).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UserNotExist,
                format!("User '{username}' does not exist"),
            )
        })?;
        if !user.roles.insert(role_name.to_string()) {
            return Err(IoTDBError::status(
                TSStatusCode::UserAlreadyHasRole,
                format!("User '{username}' already has role '{role_name}'"),
            ));
        }
        self.persist_locked(&guard)
    }

    pub fn revoke_role_from_user(&self, role_name: &str, username: &str) -> Result<()> {
        let mut guard = self.state.write();
        let user = guard.users.get_mut(username).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UserNotExist,
                format!("User '{username}' does not exist"),
            )
        })?;
        if !user.roles.remove(role_name) {
            return Err(IoTDBError::status(
                TSStatusCode::UserNotHasRole,
                format!("User '{username}' does not have role '{role_name}'"),
            ));
        }
        self.persist_locked(&guard)
    }

    pub fn grant_user_system_privilege(
        &self,
        username: &str,
        priv_type: SystemPrivilege,
    ) -> Result<()> {
        let mut guard = self.state.write();
        let user = guard.users.get_mut(username).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UserNotExist,
                format!("User '{username}' does not exist"),
            )
        })?;
        user.privileges.system.insert(priv_type);
        self.persist_locked(&guard)
    }

    pub fn revoke_user_system_privilege(
        &self,
        username: &str,
        priv_type: SystemPrivilege,
    ) -> Result<()> {
        let mut guard = self.state.write();
        let user = guard.users.get_mut(username).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UserNotExist,
                format!("User '{username}' does not exist"),
            )
        })?;
        user.privileges.system.remove(&priv_type);
        self.persist_locked(&guard)
    }

    pub fn grant_role_system_privilege(
        &self,
        role_name: &str,
        priv_type: SystemPrivilege,
    ) -> Result<()> {
        let mut guard = self.state.write();
        let role = guard.roles.get_mut(role_name).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::RoleNotExist,
                format!("Role '{role_name}' does not exist"),
            )
        })?;
        role.privileges.system.insert(priv_type);
        self.persist_locked(&guard)
    }

    pub fn revoke_role_system_privilege(
        &self,
        role_name: &str,
        priv_type: SystemPrivilege,
    ) -> Result<()> {
        let mut guard = self.state.write();
        let role = guard.roles.get_mut(role_name).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::RoleNotExist,
                format!("Role '{role_name}' does not exist"),
            )
        })?;
        role.privileges.system.remove(&priv_type);
        self.persist_locked(&guard)
    }

    pub fn grant_user_tree_privilege(
        &self,
        username: &str,
        path_pattern: &str,
        priv_type: TreePrivilege,
    ) -> Result<()> {
        PartialPath::parse(path_pattern)?;
        let mut guard = self.state.write();
        let user = guard.users.get_mut(username).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UserNotExist,
                format!("User '{username}' does not exist"),
            )
        })?;
        user.privileges
            .tree_paths
            .entry(path_pattern.to_string())
            .or_default()
            .insert(priv_type);
        self.persist_locked(&guard)
    }

    pub fn revoke_user_tree_privilege(
        &self,
        username: &str,
        path_pattern: &str,
        priv_type: TreePrivilege,
    ) -> Result<()> {
        let mut guard = self.state.write();
        let user = guard.users.get_mut(username).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UserNotExist,
                format!("User '{username}' does not exist"),
            )
        })?;
        if let Some(set) = user.privileges.tree_paths.get_mut(path_pattern) {
            set.remove(&priv_type);
            if set.is_empty() {
                user.privileges.tree_paths.remove(path_pattern);
            }
        }
        self.persist_locked(&guard)
    }

    pub fn grant_role_tree_privilege(
        &self,
        role_name: &str,
        path_pattern: &str,
        priv_type: TreePrivilege,
    ) -> Result<()> {
        PartialPath::parse(path_pattern)?;
        let mut guard = self.state.write();
        let role = guard.roles.get_mut(role_name).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::RoleNotExist,
                format!("Role '{role_name}' does not exist"),
            )
        })?;
        role.privileges
            .tree_paths
            .entry(path_pattern.to_string())
            .or_default()
            .insert(priv_type);
        self.persist_locked(&guard)
    }

    pub fn grant_user_table_privilege(
        &self,
        username: &str,
        scope: TableScope,
        priv_type: TablePrivilege,
    ) -> Result<()> {
        let mut guard = self.state.write();
        let user = guard.users.get_mut(username).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UserNotExist,
                format!("User '{username}' does not exist"),
            )
        })?;
        user.privileges
            .table_scopes
            .entry(scope.key())
            .or_insert_with(|| (scope, BTreeSet::new()))
            .1
            .insert(priv_type);
        self.persist_locked(&guard)
    }

    pub fn revoke_user_table_privilege(
        &self,
        username: &str,
        scope: &TableScope,
        priv_type: TablePrivilege,
    ) -> Result<()> {
        let mut guard = self.state.write();
        let user = guard.users.get_mut(username).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UserNotExist,
                format!("User '{username}' does not exist"),
            )
        })?;
        let key = scope.key();
        if let Some((_, set)) = user.privileges.table_scopes.get_mut(&key) {
            set.remove(&priv_type);
            if set.is_empty() {
                user.privileges.table_scopes.remove(&key);
            }
        }
        self.persist_locked(&guard)
    }

    pub fn grant_role_table_privilege(
        &self,
        role_name: &str,
        scope: TableScope,
        priv_type: TablePrivilege,
    ) -> Result<()> {
        let mut guard = self.state.write();
        let role = guard.roles.get_mut(role_name).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::RoleNotExist,
                format!("Role '{role_name}' does not exist"),
            )
        })?;
        role.privileges
            .table_scopes
            .entry(scope.key())
            .or_insert_with(|| (scope, BTreeSet::new()))
            .1
            .insert(priv_type);
        self.persist_locked(&guard)
    }

    pub fn revoke_role_table_privilege(
        &self,
        role_name: &str,
        scope: &TableScope,
        priv_type: TablePrivilege,
    ) -> Result<()> {
        let mut guard = self.state.write();
        let role = guard.roles.get_mut(role_name).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::RoleNotExist,
                format!("Role '{role_name}' does not exist"),
            )
        })?;
        let key = scope.key();
        if let Some((_, set)) = role.privileges.table_scopes.get_mut(&key) {
            set.remove(&priv_type);
            if set.is_empty() {
                role.privileges.table_scopes.remove(&key);
            }
        }
        self.persist_locked(&guard)
    }

    /// Checks whether `username` has `priv_type` on tree path `target`.
    pub fn check_tree_privilege(
        &self,
        username: &str,
        target: &PartialPath,
        priv_type: TreePrivilege,
    ) -> Result<()> {
        if username == SUPER_USER {
            return Ok(());
        }
        let guard = self.state.read();
        let user = guard.users.get(username).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UserNotExist,
                format!("User '{username}' does not exist"),
            )
        })?;
        if user.privileges.has_tree(target, priv_type) {
            return Ok(());
        }
        for role_name in &user.roles {
            if let Some(role) = guard.roles.get(role_name) {
                if role.privileges.has_tree(target, priv_type) {
                    return Ok(());
                }
            }
        }
        Err(IoTDBError::status(
            TSStatusCode::NoPermission,
            format!("No permissions for {priv_type:?} on {target}"),
        ))
    }

    /// Checks whether `username` has `priv_type` on table-model `(database, table)`.
    pub fn check_table_privilege(
        &self,
        username: &str,
        database: &str,
        table: Option<&str>,
        priv_type: TablePrivilege,
    ) -> Result<()> {
        if username == SUPER_USER {
            return Ok(());
        }
        let guard = self.state.read();
        let user = guard.users.get(username).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UserNotExist,
                format!("User '{username}' does not exist"),
            )
        })?;
        if user.privileges.system.contains(&SystemPrivilege::System)
            || user.privileges.has_table(database, table, priv_type)
        {
            return Ok(());
        }
        for role_name in &user.roles {
            if let Some(role) = guard.roles.get(role_name) {
                if role.privileges.system.contains(&SystemPrivilege::System)
                    || role.privileges.has_table(database, table, priv_type)
                {
                    return Ok(());
                }
            }
        }
        Err(IoTDBError::status(
            TSStatusCode::NoPermission,
            format!("No permissions for {priv_type:?} on {database}.{table:?}"),
        ))
    }

    /// Checks whether `username` can see `database` (`USE`, `SHOW DATABASES`, `SHOW TABLES`).
    pub fn has_any_table_privilege_in_db(&self, username: &str, database: &str) -> Result<bool> {
        if username == SUPER_USER || database.eq_ignore_ascii_case("information_schema") {
            return Ok(true);
        }
        let guard = self.state.read();
        let user = guard.users.get(username).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UserNotExist,
                format!("User '{username}' does not exist"),
            )
        })?;
        if user.privileges.system.contains(&SystemPrivilege::System)
            || user.privileges.has_any_table_in_db(database)
        {
            return Ok(true);
        }
        for role_name in &user.roles {
            if let Some(role) = guard.roles.get(role_name) {
                if role.privileges.system.contains(&SystemPrivilege::System)
                    || role.privileges.has_any_table_in_db(database)
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Checks whether `username` can see `(database, table)` (`SHOW TABLES`, `DESCRIBE`, `SHOW CREATE TABLE`).
    pub fn has_any_table_privilege_on_table(
        &self,
        username: &str,
        database: &str,
        table: &str,
    ) -> Result<bool> {
        if username == SUPER_USER || database.eq_ignore_ascii_case("information_schema") {
            return Ok(true);
        }
        let guard = self.state.read();
        let user = guard.users.get(username).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UserNotExist,
                format!("User '{username}' does not exist"),
            )
        })?;
        if user.privileges.system.contains(&SystemPrivilege::System)
            || user.privileges.has_any_table_on(database, table)
        {
            return Ok(true);
        }
        for role_name in &user.roles {
            if let Some(role) = guard.roles.get(role_name) {
                if role.privileges.system.contains(&SystemPrivilege::System)
                    || role.privileges.has_any_table_on(database, table)
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    pub fn check_system_privilege(&self, username: &str, priv_type: SystemPrivilege) -> Result<()> {
        if username == SUPER_USER {
            return Ok(());
        }
        let guard = self.state.read();
        let user = guard.users.get(username).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UserNotExist,
                format!("User '{username}' does not exist"),
            )
        })?;
        if user.privileges.system.contains(&priv_type) {
            return Ok(());
        }
        for role_name in &user.roles {
            if let Some(role) = guard.roles.get(role_name) {
                if role.privileges.system.contains(&priv_type) {
                    return Ok(());
                }
            }
        }
        Err(IoTDBError::status(
            TSStatusCode::NoPermission,
            format!("No permissions for system privilege {priv_type:?}"),
        ))
    }

    pub fn list_users(&self) -> Vec<String> {
        self.state.read().users.keys().cloned().collect()
    }

    pub fn list_roles(&self) -> Vec<String> {
        self.state.read().roles.keys().cloned().collect()
    }

    pub fn list_user_privileges(&self, username: &str) -> Result<PrivilegeSet> {
        let guard = self.state.read();
        let user = guard.users.get(username).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UserNotExist,
                format!("User '{username}' does not exist"),
            )
        })?;
        Ok(user.privileges.clone())
    }

    pub fn list_role_privileges(&self, role_name: &str) -> Result<PrivilegeSet> {
        let guard = self.state.read();
        let role = guard.roles.get(role_name).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::RoleNotExist,
                format!("Role '{role_name}' does not exist"),
            )
        })?;
        Ok(role.privileges.clone())
    }

    pub fn list_user_roles(&self, username: &str) -> Result<Vec<String>> {
        let guard = self.state.read();
        let user = guard.users.get(username).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UserNotExist,
                format!("User '{username}' does not exist"),
            )
        })?;
        Ok(user.roles.iter().cloned().collect())
    }

    pub fn list_users_of_role(&self, role_name: &str) -> Result<Vec<String>> {
        let guard = self.state.read();
        if !guard.roles.contains_key(role_name) {
            return Err(IoTDBError::status(
                TSStatusCode::RoleNotExist,
                format!("Role '{role_name}' does not exist"),
            ));
        }
        Ok(guard
            .users
            .values()
            .filter(|u| u.roles.contains(role_name))
            .map(|u| u.name.clone())
            .collect())
    }
}

fn ensure_root_user(state: &mut AuthState) {
    state
        .users
        .entry(SUPER_USER.to_string())
        .or_insert_with(|| UserRecord {
            name: SUPER_USER.to_string(),
            password_hash: hash_password_pbkdf2(DEFAULT_ROOT_PASSWORD),
            roles: BTreeSet::new(),
            privileges: PrivilegeSet::default(),
        });
}

/// Pure-Rust RFC 1321 MD5 digest formatted as lowercase 32-char hex string
/// (compatible with Java IoTDB `AuthUtils.encryptPassword`).
pub fn md5_hex(input: &[u8]) -> String {
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5,
        9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10,
        15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
        0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
        0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
        0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
        0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
        0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
        0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
        0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
        0xeb86d391,
    ];

    let mut msg = input.to_vec();
    let bit_len = (input.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());

    let mut a0: u32 = 0x67452301;
    let mut b0: u32 = 0xefcdab89;
    let mut c0: u32 = 0x98badcfe;
    let mut d0: u32 = 0x10325476;

    for chunk in msg.chunks_exact(64) {
        let mut m = [0u32; 16];
        for (i, w) in m.iter_mut().enumerate() {
            *w = u32::from_le_bytes(chunk[i * 4..i * 4 + 4].try_into().unwrap());
        }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = match i {
                0..=15 => ((b & c) | ((!b) & d), i),
                16..=31 => ((d & b) | ((!d) & c), (5 * i + 1) % 16),
                32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | (!d)), (7 * i) % 16),
            };
            let f = f.wrapping_add(a).wrapping_add(K[i]).wrapping_add(m[g]);
            a = d;
            d = c;
            c = b;
            b = b.wrapping_add(f.rotate_left(S[i]));
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }

    let mut out = String::with_capacity(32);
    for w in [a0, b0, c0, d0] {
        for byte in w.to_le_bytes() {
            use std::fmt::Write;
            let _ = write!(&mut out, "{byte:02x}");
        }
    }
    out
}
