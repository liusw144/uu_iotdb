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

    Write-Host "==> cargo test"
    if ($Full) {
        cargo test --workspace --features java-compat
    } else {
        cargo test --workspace
    }
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    if (Get-Command cargo-deny -ErrorAction SilentlyContinue) {
        Write-Host "==> cargo deny check licenses"
        cargo deny check licenses
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    }
} finally {
    Pop-Location
}
