// Ported from: iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/utils/NodeUrlUtils.java
//! IPv4 / IPv6 / hostname dual-stack `host:port` formatting and parsing utilities (IoTDB 2.0.12).

use std::net::Ipv6Addr;

use crate::status::{IoTDBError, Result, TSStatusCode};

/// Strips surrounding `[` and `]` brackets from a bracketed IPv6 literal (if present).
pub fn strip_ipv6_brackets(host: &str) -> &str {
    let trimmed = host.trim();
    if let Some(inner) = trimmed.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
        inner
    } else {
        trimmed
    }
}

/// Returns `true` when `host` is an IPv6 literal (bracketed or unbracketed, including scoped
/// link-local addresses such as `fe80::1%eth0`).
pub fn is_ipv6_literal(host: &str) -> bool {
    let inner = strip_ipv6_brackets(host);
    inner.parse::<Ipv6Addr>().is_ok() || inner.contains(':')
}

/// Formats `(host, port)` as a valid socket/URL endpoint string:
/// - IPv6 literals are bracketed: `("::1", 10720)` -> `"[::1]:10720"`, `("::", 6667)` -> `"[::]:6667"`
/// - Already-bracketed IPv6 literals are not double-bracketed: `("[::1]", 10720)` -> `"[::1]:10720"`
/// - IPv4 and DNS hostnames remain unbracketed: `("127.0.0.1", 6667)` -> `"127.0.0.1:6667"`
pub fn format_host_port(host: &str, port: u16) -> String {
    let h = strip_ipv6_brackets(host);
    if is_ipv6_literal(h) {
        format!("[{h}]:{port}")
    } else {
        format!("{h}:{port}")
    }
}

/// Parses a `host:port` or `[ipv6]:port` endpoint string into `(canonical_host, port)`.
///
/// The returned `canonical_host` is always unbracketed (e.g. `"::1"`, `"::"`, `"127.0.0.1"`,
/// `"confignode-1"`), making it safe to pass back into [`format_host_port`] or store in
/// `DataNodeLocation` / `ConfigNodeLocation`.
pub fn parse_host_port(addr: &str) -> Result<(String, u16)> {
    let trimmed = addr.trim();
    if trimmed.is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            "empty host:port address",
        ));
    }

    if let Some(rest) = trimmed.strip_prefix('[') {
        let Some((host_part, after_bracket)) = rest.split_once(']') else {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("unclosed '[' in IPv6 address '{trimmed}'"),
            ));
        };
        let host = host_part.trim();
        if host.is_empty() || host.contains('[') || host.contains(']') {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("invalid IPv6 host in '{trimmed}'"),
            ));
        }
        let Some(port_str) = after_bracket.strip_prefix(':') else {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("missing ':port' after bracketed IPv6 host in '{trimmed}'"),
            ));
        };
        let port = port_str.parse::<u16>().map_err(|_| {
            IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("invalid port '{port_str}' in '{trimmed}'"),
            )
        })?;
        return Ok((host.to_string(), port));
    }

    let colon_count = trimmed.bytes().filter(|&b| b == b':').count();
    if colon_count == 0 {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("missing ':port' in address '{trimmed}'"),
        ));
    }
    if colon_count > 1 {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("unbracketed IPv6 address '{trimmed}' must be formatted as '[ipv6]:port'"),
        ));
    }

    let (host_part, port_str) = trimmed.split_once(':').ok_or_else(|| {
        IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("invalid host:port '{trimmed}'"),
        )
    })?;
    let host = host_part.trim();
    if host.is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("empty host in '{trimmed}'"),
        ));
    }
    let port = port_str.parse::<u16>().map_err(|_| {
        IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("invalid port '{port_str}' in '{trimmed}'"),
        )
    })?;
    Ok((host.to_string(), port))
}

/// Resolves a reachable default advertise host from a bind host:
/// - `"0.0.0.0"` -> `"127.0.0.1"`
/// - `"::"` or `"[::]"` -> `"::1"`
/// - Any other host -> unbracketed canonical host
pub fn default_advertise_host(bind_host: &str) -> String {
    let h = strip_ipv6_brackets(bind_host);
    match h {
        "0.0.0.0" => "127.0.0.1".to_string(),
        "::" => "::1".to_string(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_and_parse_ipv4_dns_and_ipv6_roundtrip() {
        assert_eq!(format_host_port("127.0.0.1", 6667), "127.0.0.1:6667");
        assert_eq!(
            format_host_port("confignode-1", 10720),
            "confignode-1:10720"
        );
        assert_eq!(format_host_port("::1", 10720), "[::1]:10720");
        assert_eq!(format_host_port("[::1]", 10720), "[::1]:10720");
        assert_eq!(format_host_port("::", 6667), "[::]:6667");
        assert_eq!(
            format_host_port("2001:db8::1", 10730),
            "[2001:db8::1]:10730"
        );

        assert_eq!(
            parse_host_port("[::1]:10720").unwrap(),
            ("::1".to_string(), 10720)
        );
        assert_eq!(
            parse_host_port("[::]:6667").unwrap(),
            ("::".to_string(), 6667)
        );
        assert_eq!(
            parse_host_port("[2001:db8::42]:18080").unwrap(),
            ("2001:db8::42".to_string(), 18080)
        );
        assert_eq!(
            parse_host_port("127.0.0.1:6667").unwrap(),
            ("127.0.0.1".to_string(), 6667)
        );
        assert_eq!(
            parse_host_port("datanode-1:10730").unwrap(),
            ("datanode-1".to_string(), 10730)
        );

        // Invalid forms rejected cleanly
        assert!(parse_host_port("").is_err());
        assert!(parse_host_port("::1").is_err());
        assert!(parse_host_port("::1:10720").is_err());
        assert!(parse_host_port("[::1:10720").is_err());
        assert!(parse_host_port("[::1]").is_err());
        assert!(parse_host_port("[::1]:99999").is_err());
        assert!(parse_host_port(":6667").is_err());
        assert!(parse_host_port("localhost").is_err());

        // Wildcard advertise defaults
        assert_eq!(default_advertise_host("0.0.0.0"), "127.0.0.1");
        assert_eq!(default_advertise_host("::"), "::1");
        assert_eq!(default_advertise_host("[::]"), "::1");
        assert_eq!(default_advertise_host("[::1]"), "::1");
        assert_eq!(default_advertise_host("datanode-1"), "datanode-1");
    }

    #[test]
    fn ipv6_loopback_tcp_bind_and_connect() {
        let bind_addr = format_host_port("::1", 0);
        assert_eq!(bind_addr, "[::1]:0");
        let Ok(listener) = std::net::TcpListener::bind(&bind_addr) else {
            // Skip cleanly only on rare environments where OS disabled IPv6 loopback entirely.
            return;
        };
        let local = listener.local_addr().unwrap();
        assert!(local.is_ipv6());
        let formatted = format_host_port(&local.ip().to_string(), local.port());
        let (parsed_host, parsed_port) = parse_host_port(&formatted).unwrap();
        assert_eq!(parsed_host, "::1");
        assert_eq!(parsed_port, local.port());
        let _client = std::net::TcpStream::connect(&formatted).unwrap();
    }
}
