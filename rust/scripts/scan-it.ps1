$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$itRoot = Join-Path $repoRoot 'integration-test\src\test\java'
$outCsv = Join-Path $repoRoot 'rust\porting\it-inventory.csv'

$files = Get-ChildItem -Path $itRoot -Recurse -Filter '*IT.java' | Sort-Object FullName
$rows = New-Object System.Collections.Generic.List[string]
$rows.Add('class,path,area,model,categories,java_status,rust_status')

foreach ($f in $files) {
    $relPath = $f.FullName.Substring($repoRoot.Length + 1).Replace('\', '/')
    $content = Get-Content -Path $f.FullName -Raw -Encoding UTF8

    $pkg = ''
    if ($content -match '(?m)^\s*package\s+([a-zA-Z0-9_.]+)\s*;') {
        $pkg = $Matches[1]
    }
    $fqcn = if ($pkg) { "$pkg.$($f.BaseName)" } else { $f.BaseName }

    # Area is the first segment after org.apache.iotdb.
    $area = 'other'
    if ($pkg -match '^org\.apache\.iotdb\.([a-zA-Z0-9_]+)') {
        $area = $Matches[1]
    }

    # Extract @Category({...}) class names
    $cats = @()
    if ($content -match '(?s)@Category\s*\(\s*\{([^}]*)\}\s*\)') {
        $rawCats = $Matches[1]
        $cats = [regex]::Matches($rawCats, '([A-Za-z0-9_]+)\.class') | ForEach-Object { $_.Groups[1].Value }
    } elseif ($content -match '@Category\s*\(\s*([A-Za-z0-9_]+)\.class\s*\)') {
        $cats = @($Matches[1])
    }
    $catStr = ($cats | Select-Object -Unique) -join ';'

    # Determine model: table vs tree
    $isTable = ($relPath -match '/relational/') -or
               ($catStr -match 'Table') -or
               ($content -match 'BaseEnv\.TABLE_SQL_DIALECT|ITableSession|getTableConnection|sql_dialect\s*=\s*table|"table"\.equalsIgnoreCase')
    $model = if ($isTable) { 'table' } else { 'tree' }

    $rows.Add("$fqcn,$relPath,$area,$model,$catStr,NOT_RUN,NOT_RUN")
}

$rows | Set-Content -Path $outCsv -Encoding UTF8
Write-Host ("Scanned {0} IT files -> {1}" -f $files.Count, $outCsv)
