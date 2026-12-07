param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet('start', 'stop', 'clean', 'status')]
    [string]$Action
)

$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$workRoot = Join-Path $repoRoot 'rust\.work'
$iotdbHome = Join-Path $workRoot 'java-server'

function Test-TcpPort([int]$Port) {
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $iar = $client.BeginConnect('127.0.0.1', $Port, $null, $null)
        if ($iar.AsyncWaitHandle.WaitOne(300, $false) -and $client.Connected) {
            $client.EndConnect($iar)
            return $true
        }
        return $false
    } catch {
        return $false
    } finally {
        $client.Close()
    }
}

function Get-ServerProcesses {
    if (-not (Test-Path $iotdbHome)) { return @() }
    $normHome = (Resolve-Path $iotdbHome).Path.ToLowerInvariant()
    $slashHome = $normHome.Replace('\', '/')
    Get-CimInstance Win32_Process -Filter "name = 'java.exe' OR name = 'javaw.exe'" | Where-Object {
        $cmd = $_.CommandLine
        if (-not $cmd) { return $false }
        $lc = $cmd.ToLowerInvariant()
        $lc.Contains($normHome) -or $lc.Contains($slashHome)
    }
}

function Ensure-Extracted {
    $cnBat = Join-Path $iotdbHome 'sbin\windows\start-confignode.bat'
    if (Test-Path $cnBat) { return }

    $distZip = Join-Path $repoRoot 'distribution\target\apache-iotdb-2.0.12-all-bin.zip'
    if (-not (Test-Path $distZip)) {
        Write-Error "Distribution zip not found at $distZip. Run rust/scripts/java-build.ps1 first."
        exit 1
    }

    Write-Host "==> Extracting $distZip to $iotdbHome ..."
    New-Item -ItemType Directory -Force -Path $workRoot | Out-Null
    $tmpExtract = Join-Path $workRoot 'java-server-extract'
    if (Test-Path $tmpExtract) { Remove-Item -Recurse -Force $tmpExtract }
    Expand-Archive -Path $distZip -DestinationPath $tmpExtract -Force

    $foundBat = Get-ChildItem -Path $tmpExtract -Recurse -Filter 'start-confignode.bat' | Select-Object -First 1
    if (-not $foundBat) {
        Write-Error "Could not locate start-confignode.bat inside extracted archive."
        exit 1
    }
    # sbin\windows\start-confignode.bat -> parent is windows, parent.parent is sbin, parent.parent.parent is IOTDB_HOME
    $extractedRoot = $foundBat.Directory.Parent.Parent.FullName
    if (Test-Path $iotdbHome) { Remove-Item -Recurse -Force $iotdbHome }
    Move-Item -Path $extractedRoot -Destination $iotdbHome
    if (Test-Path $tmpExtract) { Remove-Item -Recurse -Force $tmpExtract }
    Write-Host "==> Extracted IoTDB to $iotdbHome"
}

function Stop-JavaServer {
    $procs = @(Get-ServerProcesses)
    if ($procs.Count -eq 0) {
        Write-Host "==> Java IoTDB server is not running."
        return
    }
    # Stop DataNode before ConfigNode
    $dnProcs = $procs | Where-Object { $_.CommandLine -match 'DataNode|EdgeNode' }
    $cnProcs = $procs | Where-Object { $_.CommandLine -notmatch 'DataNode|EdgeNode' }
    foreach ($p in @($dnProcs) + @($cnProcs)) {
        if ($p) {
            Write-Host "==> Stopping Java PID $($p.ProcessId) ..."
            Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue
        }
    }
    $deadline = (Get-Date).AddSeconds(20)
    while ((Get-Date) -lt $deadline) {
        if (-not (Test-TcpPort 6667) -and -not (Test-TcpPort 10710) -and @(Get-ServerProcesses).Count -eq 0) {
            Write-Host "==> Java IoTDB server stopped."
            return
        }
        Start-Sleep -Milliseconds 500
    }
    Write-Warning "Timed out waiting for ports 6667/10710 to release completely."
}

switch ($Action) {
    'status' {
        $procs = @(Get-ServerProcesses)
        $p6667 = Test-TcpPort 6667
        $p10710 = Test-TcpPort 10710
        Write-Host ("JavaProcesses={0} Port10710(CN)={1} Port6667(DN)={2}" -f $procs.Count, $p10710, $p6667)
        foreach ($p in $procs) {
            Write-Host ("  PID={0}" -f $p.ProcessId)
        }
    }
    'stop' {
        Stop-JavaServer
    }
    'clean' {
        Stop-JavaServer
        foreach ($sub in 'data', 'logs') {
            $target = Join-Path $iotdbHome $sub
            if (Test-Path $target) {
                Write-Host "==> Removing $target ..."
                Remove-Item -Recurse -Force $target
            }
        }
        Write-Host "==> Clean complete."
    }
    'start' {
        Ensure-Extracted
        $procs = @(Get-ServerProcesses)
        if ($procs.Count -gt 0 -and (Test-TcpPort 6667)) {
            Write-Host "==> Java IoTDB server already running on 127.0.0.1:6667."
            exit 0
        }
        if ($procs.Count -gt 0) {
            Write-Host "==> Cleaning up partial Java IoTDB processes before start..."
            Stop-JavaServer
        }
        if (Test-TcpPort 6667) {
            Write-Error "Port 6667 is already occupied by another process."
            exit 1
        }

        if (-not $env:JAVA_HOME) {
            $machJava = [Environment]::GetEnvironmentVariable('JAVA_HOME', 'Machine')
            if ($machJava) { $env:JAVA_HOME = $machJava }
        }
        $env:IOTDB_HOME = (Resolve-Path $iotdbHome).Path
        $env:IOTDB_NO_PAUSE = '1'

        $logDir = Join-Path $env:IOTDB_HOME 'logs'
        New-Item -ItemType Directory -Force -Path $logDir | Out-Null

        $cnBat = Join-Path $env:IOTDB_HOME 'sbin\windows\start-confignode.bat'
        $dnBat = Join-Path $env:IOTDB_HOME 'sbin\windows\start-datanode.bat'

        Write-Host "==> Starting ConfigNode..."
        Start-Process -FilePath 'cmd.exe' `
            -ArgumentList '/c', "`"$cnBat`"" `
            -WorkingDirectory $env:IOTDB_HOME `
            -WindowStyle Hidden `
            -RedirectStandardOutput (Join-Path $logDir 'cn-console-out.log') `
            -RedirectStandardError (Join-Path $logDir 'cn-console-err.log') | Out-Null

        $cnDeadline = (Get-Date).AddSeconds(60)
        while (-not (Test-TcpPort 10710)) {
            if ((Get-Date) -gt $cnDeadline) {
                Write-Error "Timed out waiting for ConfigNode port 10710. Check $logDir\cn-console-*.log"
                exit 1
            }
            Start-Sleep -Milliseconds 500
        }
        Write-Host "==> ConfigNode listening on 10710. Starting DataNode..."

        Start-Process -FilePath 'cmd.exe' `
            -ArgumentList '/c', "`"$dnBat`"" `
            -WorkingDirectory $env:IOTDB_HOME `
            -WindowStyle Hidden `
            -RedirectStandardOutput (Join-Path $logDir 'dn-console-out.log') `
            -RedirectStandardError (Join-Path $logDir 'dn-console-err.log') | Out-Null

        $dnDeadline = (Get-Date).AddSeconds(90)
        while (-not (Test-TcpPort 6667)) {
            if ((Get-Date) -gt $dnDeadline) {
                Write-Error "Timed out waiting for DataNode port 6667. Check $logDir\dn-console-*.log"
                exit 1
            }
            Start-Sleep -Milliseconds 500
        }
        Start-Sleep -Seconds 2
        Write-Host "==> Java IoTDB server started and listening on 127.0.0.1:6667."
    }
}
