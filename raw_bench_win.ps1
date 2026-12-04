<#
.SYNOPSIS
Raw-TCP + disk-I/O baseline benchmark runner (Windows).
Mirrors the raw section of run_multiserver_benchmark.sh: 5 servers x RAW_DURATION
seconds under bombard.exe (500 threads), rotated order, $Runs rounds.
Outputs name|peak avg|errors lines to %TEMP%\raw_multirun_win.txt
#>
param(
    [int]$RawDuration = 8,
    [int]$Runs = 3
)

$ErrorActionPreference = "Stop"
$RootDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$RawOut = Join-Path $env:TEMP "raw_multirun_win.txt"
if (Test-Path $RawOut) { Remove-Item $RawOut -Force }

function Wait-ForPort([int]$Port) {
    for ($i = 0; $i -lt 50; $i++) {
        try {
            $tcp = New-Object System.Net.Sockets.TcpClient("127.0.0.1", $Port)
            $tcp.Close()
            return $true
        } catch {
            Start-Sleep -Milliseconds 150
        }
    }
    return $false
}

function Invoke-RawTarget([string]$Name, [int]$Port, [string]$Exe, [string[]]$ArgList, [string]$LogFile) {
    $spa = @{
        FilePath               = $Exe
        RedirectStandardOutput = $LogFile
        RedirectStandardError  = "$LogFile.err"
        PassThru               = $true
        NoNewWindow            = $true
    }
    if ($ArgList -and $ArgList.Count -gt 0) { $spa['ArgumentList'] = $ArgList }
    $proc = Start-Process @spa
    try {
        if (-not (Wait-ForPort $Port)) { throw "Raw server $Name failed to bind :$Port" }
        $bomb = Start-Process -FilePath (Join-Path $RootDir "bombard.exe") -ArgumentList "$Port" -PassThru -NoNewWindow -RedirectStandardOutput "$LogFile.bomb" -RedirectStandardError "$LogFile.bomberr"
        Start-Sleep -Seconds $RawDuration
        if (-not $bomb.HasExited) { Stop-Process -Id $bomb.Id -Force -ErrorAction SilentlyContinue }
    } catch {
        Write-Host "[SKIP] Raw $Name : $_" -ForegroundColor Yellow
        return
    } finally {
        if (-not $proc.HasExited) { Stop-Process -Id $proc.Id -Force -ErrorAction SilentlyContinue }
    }
    Start-Sleep -Seconds 1
    $logFiles = @($LogFile, "$LogFile.err") | Where-Object { Test-Path $_ }
    if ($logFiles.Count -gt 0) {
        $thr = @(Select-String -Path $logFiles -Pattern 'Throughput: (\d+)' | ForEach-Object { [double]$_.Matches[0].Groups[1].Value } | Where-Object { $_ -gt 1000 })
        $peak = 0; $sum = 0.0; $cnt = 0
        foreach ($v in $thr) { $sum += $v; $cnt++; if ($v -gt $peak) { $peak = $v } }
        $avg = if ($cnt -gt 0) { $sum / $cnt } else { 0 }
        $errs = @(Select-String -Path $logFiles -Pattern 'Total Errors: (\d+)' | ForEach-Object { [int]$_.Matches[0].Groups[1].Value })
        $errCount = if ($errs.Count -gt 0) { $errs[-1] } else { 0 }
        Add-Content -Path $RawOut -Value "$Name|$([math]::Round($peak)) $([math]::Round($avg))|$errCount"
        Write-Host "  $Name : peak=$([math]::Round($peak)) avg=$([math]::Round($avg)) errors=$errCount" -ForegroundColor Green
    }
    Start-Sleep -Seconds 2
}

for ($round = 1; $round -le $Runs; $round++) {
    Write-Host "`n##########################################################" -ForegroundColor Magenta
    Write-Host "  RAW-TCP ROUND $round / $Runs (Rotated Server Order)   " -ForegroundColor Magenta
    Write-Host "##########################################################" -ForegroundColor Magenta

    for ($offset = 0; $offset -lt 5; $offset++) {
        $idx = ($offset + $round - 1) % 5
        switch ($idx) {
            0 { Invoke-RawTarget "Go Safe" 8080 (Join-Path $RootDir "go-server-safe.exe") @() "$env:TEMP\w_r${round}_raw_gosafe.log" }
            1 { Invoke-RawTarget "Go Unsafe" 8082 (Join-Path $RootDir "go-server-unsafe.exe") @() "$env:TEMP\w_r${round}_raw_gounsafe.log" }
            2 { Invoke-RawTarget "Java 21 Netty" 8081 "java" @("-jar",(Join-Path $RootDir "target\netty-echo-1.0-SNAPSHOT.jar")) "$env:TEMP\w_r${round}_raw_java.log" }
            3 { Invoke-RawTarget "C# Idiomatic" 8083 (Join-Path $RootDir "bin_safe_win\csharp_safe.exe") @() "$env:TEMP\w_r${round}_raw_cssafe.log" }
            4 { Invoke-RawTarget "C# Frankenstein" 8084 (Join-Path $RootDir "bin_frank_win\csharp_frankenstein.exe") @() "$env:TEMP\w_r${round}_raw_csfrank.log" }
        }
    }
}

Write-Host "`nRaw results saved to $RawOut" -ForegroundColor Green
