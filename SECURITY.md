# Security Policy

## Supported Versions

Security fixes and dependency updates are actively maintained on the latest `main` branch and the most recent minor release series:

| Version | Supported |
| --- | --- |
| `v0.3.x` / `main` | Yes |
| `< v0.3.0` | No (please upgrade) |

## Automated Supply-Chain & Memory Safety Guarantees

- **Zero `unsafe` in handwritten code**: All 13 handwritten crates enforce `unsafe_code = "deny"` via `[workspace.lints.rust]`.
- **Automated CVE & license gating**: Every pull request, push to `main`, and daily scheduled CI run executes `cargo-deny check advisories licenses bans sources`.
- **TLS 1.2/1.3 & mTLS**: Built on `rustls` + `ring` (zero OpenSSL).
- **Release artifact verification**: Official release tags publish `SHA256SUMS.txt`, `SHA512SUMS.txt`, and GitHub SLSA build provenance attestations.

## Reporting a Vulnerability

**Please do not report security vulnerabilities through public GitHub issues.**

Instead, please report them privately via:
- **GitHub Security Advisories**: Open a private report at `https://github.com/liusw144/uu_iotdb/security/advisories/new`

Please include:
1. A description of the vulnerability and potential impact.
2. Steps to reproduce or a minimal proof-of-concept.
3. Affected version / commit SHA and target architecture (e.g., `linux-x86_64`, `linux-riscv64`, `windows-x86_64`).

We aim to acknowledge reports within **48 hours** and provide a remediation plan or patch release within **7 days** for high/critical issues.
