param([switch]$Full)
$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    Write-Host "==> cargo fmt --check"
    cargo fmt --all -- --check
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    Write-Host "==> cargo clippy"
    if ($Full) {
        cargo clippy --workspace --all-targets --features java-compat -- -D warnings
    } else {
        cargo clippy --workspace --all-targets -- -D warnings
    }
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    Write-Host "==> cargo doc (-D warnings)"
    $prevRustdocFlags = $env:RUSTDOCFLAGS
    $env:RUSTDOCFLAGS = "-D warnings"
    try {
        cargo doc --workspace --no-deps
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally {
        $env:RUSTDOCFLAGS = $prevRustdocFlags
    }

    Write-Host "==> cargo test"
    if ($Full) {
        cargo test --workspace --features java-compat
    } else {
        cargo test --workspace
    }
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    if (Get-Command cargo-deny -ErrorAction SilentlyContinue) {
        Write-Host "==> cargo deny check advisories licenses bans sources"
        cargo deny check advisories licenses bans sources
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    }
} finally {
    Pop-Location
}
