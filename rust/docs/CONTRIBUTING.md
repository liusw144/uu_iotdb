# Contributing to UU-IoTDB

Thank you for your interest in contributing to **UU-IoTDB**!

## Development Workflow

1. Fork and clone the repository:
   ```bash
   git clone https://github.com/liusw144/uu_iotdb.git
   cd uu_iotdb
   ```
2. Run the full quality gate before opening a Pull Request:
   - **Windows**: `powershell -ExecutionPolicy Bypass -File rust/scripts/check.ps1`
   - **Linux**:
     ```bash
     cd rust
     cargo fmt --all -- --check
     cargo clippy --workspace --all-targets -- -D warnings
     cargo test --workspace
     ```
3. All new Rust files ported from upstream Apache IoTDB / TsFile should include a `// Ported from: <upstream path>` header so `rust/scripts/upstream-diff.ps1` can track upstream syncs.
4. Keep `unsafe` usage at zero unless strictly justified and documented.

## License

By contributing, you agree that your contributions will be licensed under the **Apache License 2.0**.
