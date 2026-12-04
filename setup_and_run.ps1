<#
.SYNOPSIS
Windows bootstrapper + multi-round benchmark runner for all servers.
Automatically checks for and downloads/installs missing tools (.NET 10 SDK, JDK 21, Maven, Go, OpenSSL),
builds all servers & bench_client, runs multi-round rotated tests, and prints averaged results.

.EXAMPLE
powershell -ExecutionPolicy Bypass -File .\setup_and_run.ps1 -Duration 2 -Concurrency 64 -Runs 3
#>
param(
    [int]$Duration = 2,
    [int]$Concurrency = 64,
    [int]$Runs = 3,
    [int]$RawDuration = 8
)

$ErrorActionPreference = "Stop"
$RootDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$ToolsDir = Join-Path $env:USERPROFILE ".bench_tools"
New-Item -ItemType Directory -Force -Path $ToolsDir | Out-Null

function Refresh-EnvPath {
    $env:Path = [System.Environment]::GetEnvironmentVariable("Path", "Machine") + ";" +
                [System.Environment]::GetEnvironmentVariable("Path", "User") + ";" + $env:Path
}

Write-Host "==========================================================" -ForegroundColor Cyan
Write-Host "  CHECKING & INSTALLING BENCHMARK TOOLCHAINS (WINDOWS)    " -ForegroundColor Cyan
Write-Host "==========================================================" -ForegroundColor Cyan

# 1. .NET 10 SDK
$DotnetDir = Join-Path $env:USERPROFILE ".dotnet"
if (-not (Test-Path (Join-Path $DotnetDir "dotnet.exe"))) {
    $dotnetCmd = Get-Command dotnet -ErrorAction SilentlyContinue
    if ($dotnetCmd) { $DotnetDir = Split-Path $dotnetCmd.Source }
}
$env:DOTNET_ROOT = $DotnetDir
$env:Path = "$DotnetDir;$env:Path"
$hasDotnet10 = $false
if (Get-Command dotnet -ErrorAction SilentlyContinue) {
    $sdks = (& dotnet --list-sdks 2>$null) -join "`n"
    if ($sdks -match "(?m)^(10|11)\.") { $hasDotnet10 = $true }
}
if (-not $hasDotnet10) {
    Write-Host "[Setup] Installing .NET 10.0 SDK..." -ForegroundColor Yellow
    $installScript = Join-Path $ToolsDir "dotnet-install.ps1"
    Invoke-WebRequest -Uri "https://dot.net/v1/dotnet-install.ps1" -OutFile $installScript
    & $installScript -Channel 10.0 -InstallDir $DotnetDir
}

# 2. Java 21 JDK
$hasJava21 = $false
if (Get-Command java -ErrorAction SilentlyContinue) {
    $jver = (& cmd /c "java -version 2>&1") -join "`n"
    if ($jver -match '"(21|22|23|24|25)\.') { $hasJava21 = $true }
}
if (-not $hasJava21) {
    Write-Host "[Setup] Installing OpenJDK 21..." -ForegroundColor Yellow
    $jdkDir = Join-Path $ToolsDir "jdk21"
    $jdkZip = Join-Path $ToolsDir "jdk21.zip"
    if (-not (Test-Path (Join-Path $jdkDir "bin\java.exe"))) {
        Invoke-WebRequest -Uri "https://api.adoptium.net/v3/binary/latest/21/ga/windows/x64/jdk/hotspot/normal/eclipse" -OutFile $jdkZip
        $tmpExtract = Join-Path $ToolsDir "jdk_tmp"
        if (Test-Path $tmpExtract) { Remove-Item -Recurse -Force $tmpExtract }
        Expand-Archive -Path $jdkZip -DestinationPath $tmpExtract -Force
        $inner = Get-ChildItem $tmpExtract | Select-Object -First 1
        if (Test-Path $jdkDir) { Remove-Item -Recurse -Force $jdkDir }
        Move-Item $inner.FullName $jdkDir
        Remove-Item -Recurse -Force $tmpExtract
    }
    $env:JAVA_HOME = $jdkDir
    $env:Path = "$jdkDir\bin;$env:Path"
}

# 3. Apache Maven
if (-not (Get-Command mvn -ErrorAction SilentlyContinue)) {
    Write-Host "[Setup] Installing Apache Maven 3.9.9..." -ForegroundColor Yellow
    $mvnDir = Join-Path $ToolsDir "maven"
    $mvnZip = Join-Path $ToolsDir "maven.zip"
    if (-not (Test-Path (Join-Path $mvnDir "bin\mvn.cmd"))) {
        Invoke-WebRequest -Uri "https://archive.apache.org/dist/maven/maven-3/3.9.9/binaries/apache-maven-3.9.9-bin.zip" -OutFile $mvnZip
        $tmpExtract = Join-Path $ToolsDir "mvn_tmp"
        if (Test-Path $tmpExtract) { Remove-Item -Recurse -Force $tmpExtract }
        Expand-Archive -Path $mvnZip -DestinationPath $tmpExtract -Force
        $inner = Get-ChildItem $tmpExtract | Select-Object -First 1
        if (Test-Path $mvnDir) { Remove-Item -Recurse -Force $mvnDir }
        Move-Item $inner.FullName $mvnDir
        Remove-Item -Recurse -Force $tmpExtract
    }
    $env:Path = "$mvnDir\bin;$env:Path"
}

# 4. Go toolchain
if (-not (Get-Command go -ErrorAction SilentlyContinue)) {
    Write-Host "[Setup] Installing Go 1.24.2..." -ForegroundColor Yellow
    $goDir = Join-Path $ToolsDir "go"
    $goZip = Join-Path $ToolsDir "go.zip"
    if (-not (Test-Path (Join-Path $goDir "bin\go.exe"))) {
        Invoke-WebRequest -Uri "https://go.dev/dl/go1.24.2.windows-amd64.zip" -OutFile $goZip
        Expand-Archive -Path $goZip -DestinationPath $ToolsDir -Force
    }
    $env:Path = "$goDir\bin;$env:Path"
}

# 5. OpenSSL (for Netty TLS/QUIC self-signed cert generation)
if (-not (Get-Command openssl -ErrorAction SilentlyContinue)) {
    $gitOpenSsl = "C:\Program Files\Git\usr\bin\openssl.exe"
    if (Test-Path $gitOpenSsl) {
        $env:Path = "C:\Program Files\Git\usr\bin;$env:Path"
    } elseif (Get-Command winget -ErrorAction SilentlyContinue) {
        Write-Host "[Setup] Installing OpenSSL via winget..." -ForegroundColor Yellow
        & winget install --silent --accept-package-agreements --accept-source-agreements ShiningLight.OpenSSL.Light
        Refresh-EnvPath
    }
}

Set-Location $RootDir

Write-Host "`n[Build] Compiling C#, Kotlin, Java, and Go servers..." -ForegroundColor Green
& dotnet build csharp_kestrel_oop\csharp_kestrel_oop.csproj -c Release -v q
& dotnet build csharp_kestrel_native\csharp_kestrel_native.csproj -c Release -v q
& dotnet build csharp_httpsys_oop\csharp_httpsys_oop.csproj -c Release -v q
& dotnet build csharp_httpsys_native\csharp_httpsys_native.csproj -c Release -v q
& dotnet build bench_client\bench_client.csproj -c Release -v q
& dotnet publish csharp_safe\csharp_safe.csproj -c Release -o .\bin_safe_win --nologo -v q
& dotnet publish csharp_frankenstein\csharp_frankenstein.csproj -c Release -o .\bin_frank_win --nologo -v q
& go build -o go-server-safe.exe go_safe.go
& go build -o go-server-unsafe.exe go_unsafe.go
Push-Location go_spmc
& go build -o ..\go-spmc-safe.exe .\cmd\safe
& go build -o ..\go-spmc-unsafe.exe .\cmd\unsafe
Pop-Location
& mvn -q clean package
& mvn -q -f kotlin_servers\pom.xml package

$hasBombard = $false
if (Get-Command gcc -ErrorAction SilentlyContinue) {
    & gcc bombard_win.c -o bombard.exe -lws2_32 -O3
    if ($LASTEXITCODE -eq 0) { $hasBombard = $true }
}

$ClientExe = Join-Path $RootDir "bench_client\bin\Release\net10.0\bench_client.exe"
$JarPath = Join-Path $RootDir "kotlin_servers\target\kotlin-netty-benchmark-1.0-SNAPSHOT.jar"
$JsonlOut = Join-Path $env:TEMP "spmc_multirun_win.jsonl"
$RawOut = Join-Path $env:TEMP "raw_multirun_win.txt"
if (Test-Path $JsonlOut) { Remove-Item $JsonlOut -Force }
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

function Invoke-SpmcTarget([string]$Name, [int]$P1, [int]$P2, [int]$P3, [string]$Exe, [string[]]$ArgList, [string]$LogFile) {
    $proc = Start-Process -FilePath $Exe -ArgumentList $ArgList -RedirectStandardOutput $LogFile -RedirectStandardError "$LogFile.err" -PassThru -NoNewWindow
    try {
        if (-not (Wait-ForPort $P1)) { throw "Server $Name failed to bind port $P1" }
        & $ClientExe stress $Name $P1 $P2 $P3 $Duration $Concurrency $JsonlOut
    } catch {
        Write-Host "[SKIP] $Name : $_" -ForegroundColor Yellow
        return
    } finally {
        if (-not $proc.HasExited) { Stop-Process -Id $proc.Id -Force -ErrorAction SilentlyContinue }
    }
    $peakProd = 0
    if (Test-Path $LogFile) {
        $m = Select-String -Path $LogFile -Pattern 'SPMC Prod: (\d+)' | ForEach-Object { [int64]$_.Matches[0].Groups[1].Value } | Measure-Object -Maximum
        if ($m.Maximum) { $peakProd = $m.Maximum }
    }
    Add-Content -Path $JsonlOut -Value "{`"server`":`"$Name`",`"workload`":`"SPMC Single-Producer Peak`",`"rate`":$peakProd,`"unit`":`"msg/s`",`"mbps`":0,`"errors`":0}"
    Start-Sleep -Seconds 2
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
    }
    Start-Sleep -Seconds 2
}

$isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
$HttpSysTlsOop = 0
$HttpSysTlsNative = 0
$HttpSysExtraArgsOop = @("--http-only")
$HttpSysExtraArgsNative = @("--http-only")
$canRunHttpSys = $false

if ($isAdmin) {
    try {
        # Ensure URLACLs for 127.0.0.1 HTTP and HTTPS prefixes
        $everyoneSid = "*S-1-1-0"
        foreach ($url in @("http://127.0.0.1:9088/","https://127.0.0.1:9448/","http://127.0.0.1:9089/","https://127.0.0.1:9449/")) {
            & netsh http delete urlacl url="$url" 2>$null | Out-Null
            $null = & netsh http add urlacl url="$url" sddl="D:(A;;GX;;;WD)" 2>&1
            if ($LASTEXITCODE -ne 0) {
                $null = & netsh http add urlacl url="$url" user="Everyone" 2>&1
            }
        }
        $canRunHttpSys = $true

        $existingCert = Get-ChildItem Cert:\LocalMachine\My |
            Where-Object { $_.FriendlyName -eq "BenchHttpSysLocal" -and $_.HasPrivateKey -and $_.NotAfter -gt (Get-Date).AddDays(1) } |
            Select-Object -First 1
        if (-not $existingCert) {
            $existingCert = New-SelfSignedCertificate -DnsName "localhost","127.0.0.1" -CertStoreLocation "Cert:\LocalMachine\My" -FriendlyName "BenchHttpSysLocal"
        }
        $thumb = $existingCert.Thumbprint
        $appGuid = "{7c8d3b21-1a4f-4a2b-9e6c-1234567890ab}"
        $sslOk = $true
        foreach ($p in @(9448, 9449)) {
            & netsh http delete sslcert ipport="127.0.0.1:$p" 2>$null | Out-Null
            $sslOut = & netsh http add sslcert ipport="127.0.0.1:$p" certhash="$thumb" appid="$appGuid" 2>&1
            if ($LASTEXITCODE -ne 0) {
                Write-Host "[HTTP.sys] netsh sslcert failed on :$p ($sslOut)" -ForegroundColor Yellow
                $sslOk = $false
            }
        }
        if ($sslOk) {
            $HttpSysTlsOop = 9448
            $HttpSysTlsNative = 9449
            $HttpSysExtraArgsOop = @()
            $HttpSysExtraArgsNative = @()
            Write-Host "[HTTP.sys] Bound URLACLs + TLS certificates for :9448 (OOP) and :9449 (NativeAlloc)." -ForegroundColor Green
        }
    } catch {
        Write-Host "[HTTP.sys] TLS/URLACL setup warning ($_); HTTP.sys will fall back cleanly." -ForegroundColor Yellow
    }
} else {
    Write-Host "[HTTP.sys] Non-Admin PowerShell: will attempt cleartext HTTP.sys (:9088 / :9089) and skip gracefully if URLACL denied. Run as Admin for full HTTPS/H2/gRPC." -ForegroundColor Yellow
}

for ($round = 1; $round -le $Runs; $round++) {
    Write-Host "`n##########################################################" -ForegroundColor Magenta
    Write-Host "  ROUND $round / $Runs (Rotated Server Order)             " -ForegroundColor Magenta
    Write-Host "##########################################################" -ForegroundColor Magenta

    for ($offset = 0; $offset -lt 9; $offset++) {
        $idx = ($offset + $round - 1) % 9
        switch ($idx) {
            0 { Invoke-SpmcTarget "C# Kestrel OOP" 9081 9181 9441 (Join-Path $RootDir "csharp_kestrel_oop\bin\Release\net10.0\csharp_kestrel_oop.exe") @("9081","9181","9441") "$env:TEMP\w_r${round}_oop.log" }
            1 { Invoke-SpmcTarget "C# Kestrel NativeAlloc" 9082 9182 9442 (Join-Path $RootDir "csharp_kestrel_native\bin\Release\net10.0\csharp_kestrel_native.exe") @("9082","9182","9442") "$env:TEMP\w_r${round}_nat.log" }
            2 { Invoke-SpmcTarget "Kotlin Netty Port" 9083 9183 9443 "java" @("-Xms512m","-Xmx2g","-cp",$JarPath,"com.example.port.KotlinNettyPortServer","9083","9183","9443") "$env:TEMP\w_r${round}_ktp.log" }
            3 { Invoke-SpmcTarget "Kotlin Performant" 9084 9184 9444 "java" @("-Xms512m","-Xmx2g","-cp",$JarPath,"com.example.perf.KotlinPerformantServer","9084","9184","9444") "$env:TEMP\w_r${round}_ktf.log" }
            4 { Invoke-SpmcTarget "Java Netty SPMC" 9085 9185 9445 "java" @("-Xms512m","-Xmx2g","-cp",$JarPath,"com.example.java.JavaNettySpmcServer","9085","9185","9445") "$env:TEMP\w_r${round}_jav.log" }
            5 { Invoke-SpmcTarget "Go SPMC Safe" 9086 9186 9446 (Join-Path $RootDir "go-spmc-safe.exe") @("9086","9186","9446") "$env:TEMP\w_r${round}_gsafe.log" }
            6 { Invoke-SpmcTarget "Go SPMC Unsafe" 9087 9187 9447 (Join-Path $RootDir "go-spmc-unsafe.exe") @("9087","9187","9447") "$env:TEMP\w_r${round}_gunsafe.log" }
            7 {
                try {
                    Invoke-SpmcTarget "C# HTTP.sys OOP" 9088 0 $HttpSysTlsOop (Join-Path $RootDir "csharp_httpsys_oop\bin\Release\net10.0\csharp_httpsys_oop.exe") (@("9088","$HttpSysTlsOop") + $HttpSysExtraArgsOop) "$env:TEMP\w_r${round}_hsoop.log"
                } catch {
                    Write-Host "[SKIP] C# HTTP.sys OOP (Round $round): $_" -ForegroundColor Yellow
                }
            }
            8 {
                try {
                    Invoke-SpmcTarget "C# HTTP.sys NativeAlloc" 9089 0 $HttpSysTlsNative (Join-Path $RootDir "csharp_httpsys_native\bin\Release\net10.0\csharp_httpsys_native.exe") (@("9089","$HttpSysTlsNative") + $HttpSysExtraArgsNative) "$env:TEMP\w_r${round}_hsnat.log"
                } catch {
                    Write-Host "[SKIP] C# HTTP.sys NativeAlloc (Round $round): $_" -ForegroundColor Yellow
                }
            }
        }
    }
}

if ($hasBombard) {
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
} else {
    Write-Host "[SKIP] bombard.exe not built; raw-TCP baseline skipped." -ForegroundColor Yellow
}

if (Get-Command python3 -ErrorAction SilentlyContinue) {
    & python3 (Join-Path $RootDir "print_results.py") $JsonlOut $RawOut
} elseif (Get-Command python -ErrorAction SilentlyContinue) {
    & python (Join-Path $RootDir "print_results.py") $JsonlOut $RawOut
} else {
    Write-Host "`n=== AVERAGED MULTI-PROTOCOL SPMC RESULTS ($Runs RUNS) ===" -ForegroundColor Green
    $rows = Get-Content $JsonlOut | ForEach-Object { $_ | ConvertFrom-Json }
    $servers = @("C# Kestrel OOP","C# Kestrel NativeAlloc","C# HTTP.sys OOP","C# HTTP.sys NativeAlloc","Kotlin Netty Port","Kotlin Performant","Java Netty SPMC","Go SPMC Safe","Go SPMC Unsafe")
    $grouped = $rows | Group-Object workload
    $table = foreach ($g in $grouped) {
        $obj = [ordered]@{ "Protocol Workload" = $g.Name }
        foreach ($s in $servers) {
            $match = $g.Group | Where-Object { $_.server -eq $s }
            if ($match) {
                $avg = ($match | Measure-Object -Property rate -Average).Average
                $unit = ($match | Select-Object -First 1).unit
                $obj[$s] = "$([math]::Round($avg).ToString('N0')) $unit"
            } else {
                $obj[$s] = "-"
            }
        }
        [pscustomobject]$obj
    }
    $table | Format-Table -AutoSize
}
