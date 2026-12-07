<#
.SYNOPSIS
    Maps upstream Apache IoTDB / TsFile Java diffs to affected Rust crates & files using `// Ported from:` headers.
.DESCRIPTION
    Supports two modes:
      1. Git diff mode:  -From <ref1> -To <ref2> (queries `git diff --name-only <From>..<To>`)
      2. Dry-run / file list mode: -ChangedFiles @("path/to/File.java", ...)
    Outputs a Markdown sync report & draft porting task list (stdout or -Out <path>).
#>
param(
    [string]$From = "",
    [string]$To = "",
    [string]$ChangedFiles = "",
    [string]$Out = ""
)

$ErrorActionPreference = "Stop"
$rustRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$cratesDir = Join-Path $rustRoot "crates"

# 1. Build index from `// Ported from:` headers across all Rust source files.
$index = @()
Get-ChildItem $cratesDir -Recurse -Filter "*.rs" | ForEach-Object {
    $rsFile = $_
    $relRs = $rsFile.FullName.Substring($rustRoot.Length + 1).Replace('\', '/')
    $crateName = ($relRs -split '/')[1]
    $headLines = Get-Content $rsFile.FullName -TotalCount 15 -ErrorAction SilentlyContinue
    foreach ($line in $headLines) {
        if ($line -match 'Ported from:\s*(.+)$' -or $line -match '^//\s*-\s*(iotdb-\S+|rust/third_party/\S+|TS/\S+|DN/\S+|NC/\S+)') {
            $rawRef = $Matches[1].Trim()
            if ($rawRef -eq "") { continue }
            $cleanRef = ($rawRef -split '#')[0].Trim()
            $index += [PSCustomObject]@{
                JavaRef  = $cleanRef
                Crate    = $crateName
                RustFile = "rust/$relRs"
            }
        }
    }
}

# 2. Gather upstream changed Java files.
$changedList = @()
if ($ChangedFiles) {
    $changedList = @($ChangedFiles -split ',' | ForEach-Object { $_.Trim() } | Where-Object { $_ -ne "" })
} elseif ($From -and $To) {
    $changedList = @(git diff --name-only "$From..$To" | Where-Object { $_ -ne "" })
}

$lines = @()
$lines += "# Upstream Incremental Sync Report"
$lines += ""
$lines += "- **Indexed `// Ported from:` mappings**: $($index.Count)"
if ($From -and $To) {
    $lines += "- **Git Range**: ``$From`` -> ``$To``"
}
$lines += "- **Changed Upstream Files Analyzed**: $($changedList.Count)"
$lines += ""

$impacted = @()
$unmapped = @()

foreach ($cf in $changedList) {
    $normCf = $cf.Replace('\', '/')
    $baseName = [System.IO.Path]::GetFileName($normCf)
    $hits = @($index | Where-Object {
        $normCf -like "*$($_.JavaRef)*" -or
        $_.JavaRef -like "*$normCf*" -or
        ($baseName -and $_.JavaRef -like "*$baseName*")
    })
    if ($hits.Count -gt 0) {
        foreach ($h in $hits) {
            $impacted += [PSCustomObject]@{
                UpstreamFile = $normCf
                Crate        = $h.Crate
                RustFile     = $h.RustFile
                MatchedRef   = $h.JavaRef
            }
        }
    } else {
        $unmapped += $normCf
    }
}

$lines += "## Affected Rust Modules"
$lines += ""
if ($impacted.Count -eq 0) {
    $lines += "_No mapped Rust files matched the provided changes._"
} else {
    $lines += "| Upstream File | Affected Crate | Rust File | Matched Header |"
    $lines += "|---|---|---|---|"
    foreach ($item in ($impacted | Sort-Object Crate, RustFile -Unique)) {
        $lines += "| ``$($item.UpstreamFile)`` | ``$($item.Crate)`` | ``$($item.RustFile)`` | ``$($item.MatchedRef)`` |"
    }
    $lines += ""
    $lines += "## Draft Sync Tasks"
    $lines += ""
    $taskIdx = 1
    foreach ($grp in ($impacted | Group-Object Crate | Sort-Object Name)) {
        $filesStr = (($grp.Group | Select-Object -ExpandProperty RustFile -Unique) -join ", ")
        $lines += "- [ ] **SYNC-$taskIdx** (``$($grp.Name)``): Review upstream diff and sync $filesStr"
        $taskIdx++
    }
}

if ($unmapped.Count -gt 0) {
    $lines += ""
    $lines += "## Unmapped Upstream Files (Manual Triage)"
    $lines += ""
    foreach ($u in $unmapped) {
        $lines += "- ``$u``"
    }
}

$report = $lines -join "`n"
if ($Out) {
    $report | Set-Content $Out -Encoding utf8
    Write-Host "Wrote upstream sync report to $Out ($($impacted.Count) impacted mappings)"
} else {
    Write-Output $report
}
