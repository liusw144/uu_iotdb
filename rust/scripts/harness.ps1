$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$jarPath = Join-Path $repoRoot 'rust\compat\java-harness\target\java-harness.jar'

if (-not (Test-Path $jarPath)) {
    Write-Error "java-harness.jar not found at $jarPath. Build rust/compat/java-harness first."
    exit 1
}

if (-not $env:JAVA_HOME) {
    $machJava = [Environment]::GetEnvironmentVariable('JAVA_HOME', 'Machine')
    if ($machJava) { $env:JAVA_HOME = $machJava }
}
$javaExe = if ($env:JAVA_HOME -and (Test-Path (Join-Path $env:JAVA_HOME 'bin\java.exe'))) {
    Join-Path $env:JAVA_HOME 'bin\java.exe'
} else {
    'java'
}

$jvmArgs = @(
    '--add-opens=java.base/java.lang=ALL-UNNAMED',
    '--add-opens=java.base/java.util=ALL-UNNAMED',
    '--add-opens=java.base/java.nio=ALL-UNNAMED',
    '--add-opens=java.base/java.io=ALL-UNNAMED',
    '--add-opens=java.base/java.net=ALL-UNNAMED',
    '--add-opens=java.base/java.util.concurrent=ALL-UNNAMED',
    '-Dfile.encoding=UTF-8',
    '-Dsun.jnu.encoding=UTF-8',
    '-jar',
    $jarPath
) + $args

& $javaExe @jvmArgs
exit $LASTEXITCODE
