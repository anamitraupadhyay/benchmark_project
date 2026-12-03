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
    & gcc bombard.c -o bombard.exe -lws2_32 -O3 2>$null
    if ($LASTEXITCODE -eq 0) { $hasBombard = $true }
}

$ClientExe = Join-Path $RootDir "bench_client\bin\Release\net10.0\bench_client.exe"
$JarPath = Join-Path $RootDir "kotlin_servers\target\kotlin-netty-benchmark-1.0-SNAPSHOT.jar"
$JsonlOut = Join-Path $env:TEMP "spmc_multirun_win.jsonl"
if (Test-Path $JsonlOut) { Remove-Item $JsonlOut -Force }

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

for ($round = 1; $round -le $Runs; $round++) {
    Write-Host "`n##########################################################" -ForegroundColor Magenta
    Write-Host "  ROUND $round / $Runs (Rotated Server Order)             " -ForegroundColor Magenta
    Write-Host "##########################################################" -ForegroundColor Magenta

    for ($offset = 0; $offset -lt 7; $offset++) {
        $idx = ($offset + $round - 1) % 7
        switch ($idx) {
            0 { Invoke-SpmcTarget "C# Kestrel OOP" 9081 9181 9441 (Join-Path $RootDir "csharp_kestrel_oop\bin\Release\net10.0\csharp_kestrel_oop.exe") @("9081","9181","9441") "$env:TEMP\w_r${round}_oop.log" }
            1 { Invoke-SpmcTarget "C# Kestrel NativeAlloc" 9082 9182 9442 (Join-Path $RootDir "csharp_kestrel_native\bin\Release\net10.0\csharp_kestrel_native.exe") @("9082","9182","9442") "$env:TEMP\w_r${round}_nat.log" }
            2 { Invoke-SpmcTarget "Kotlin Netty Port" 9083 9183 9443 "java" @("-Xms512m","-Xmx2g","-cp",$JarPath,"com.example.port.KotlinNettyPortServer","9083","9183","9443") "$env:TEMP\w_r${round}_ktp.log" }
            3 { Invoke-SpmcTarget "Kotlin Performant" 9084 9184 9444 "java" @("-Xms512m","-Xmx2g","-cp",$JarPath,"com.example.perf.KotlinPerformantServer","9084","9184","9444") "$env:TEMP\w_r${round}_ktf.log" }
            4 { Invoke-SpmcTarget "Java Netty SPMC" 9085 9185 9445 "java" @("-Xms512m","-Xmx2g","-cp",$JarPath,"com.example.java.JavaNettySpmcServer","9085","9185","9445") "$env:TEMP\w_r${round}_jav.log" }
            5 { Invoke-SpmcTarget "Go SPMC Safe" 9086 9186 9446 (Join-Path $RootDir "go-spmc-safe.exe") @("9086","9186","9446") "$env:TEMP\w_r${round}_gsafe.log" }
            6 { Invoke-SpmcTarget "Go SPMC Unsafe" 9087 9187 9447 (Join-Path $RootDir "go-spmc-unsafe.exe") @("9087","9187","9447") "$env:TEMP\w_r${round}_gunsafe.log" }
        }
    }
}

if (Get-Command python3 -ErrorAction SilentlyContinue) {
    & python3 (Join-Path $RootDir "print_results.py") $JsonlOut
} elseif (Get-Command python -ErrorAction SilentlyContinue) {
    & python (Join-Path $RootDir "print_results.py") $JsonlOut
} else {
    Write-Host "`n=== AVERAGED MULTI-PROTOCOL SPMC RESULTS ($Runs RUNS) ===" -ForegroundColor Green
    $rows = Get-Content $JsonlOut | ForEach-Object { $_ | ConvertFrom-Json }
    $servers = @("C# Kestrel OOP","C# Kestrel NativeAlloc","Kotlin Netty Port","Kotlin Performant","Java Netty SPMC","Go SPMC Safe","Go SPMC Unsafe")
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
