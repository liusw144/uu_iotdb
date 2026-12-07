$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$harnessScript = Join-Path $PSScriptRoot 'harness.ps1'
$inventoryCsv = Join-Path $repoRoot 'rust\porting\it-inventory.csv'
$corpusDir = Join-Path $repoRoot 'rust\compat\sql-corpus'

if (Test-Path $corpusDir) {
    Remove-Item -Recurse -Force $corpusDir
}

& pwsh -File $harnessScript extract-sql `
    --repo-root $repoRoot `
    --inventory $inventoryCsv `
    --out-dir $corpusDir
if ($LASTEXITCODE -ne 0) {
    exit $LASTEXITCODE
}
