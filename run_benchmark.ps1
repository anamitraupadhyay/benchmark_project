Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "    COMPILING BENCHMARK SUITE             " -ForegroundColor Cyan
Write-Host "==========================================" -ForegroundColor Cyan

Write-Host "[1/5] Building C Load Tester..."
gcc bombard.c -o bombard.exe -lpthread -O3

Write-Host "[2/5] Building Go Safe Server..."
go build -o go-server-safe.exe go_safe.go

Write-Host "[3/5] Building Go Unsafe Server..."
go build -o go-server-unsafe.exe go_unsafe.go

Write-Host "[4/5] Building Java Netty Server..."
mvn clean package -q

Write-Host "[5/5] Building C# .NET 10 Servers..."
dotnet publish csharp_safe\csharp_safe.csproj -c Release -o .\bin_safe
dotnet publish csharp_frankenstein\csharp_frankenstein.csproj -c Release -o .\bin_frank

Write-Host "`n==========================================" -ForegroundColor Yellow
Write-Host "    BENCHMARKING GO SAFE (PORT 8080)      " -ForegroundColor Yellow
Write-Host "==========================================" -ForegroundColor Yellow
$goSafeProcess = Start-Process -FilePath ".\go-server-safe.exe" -PassThru -NoNewWindow
Start-Sleep -Seconds 2

Write-Host "Firing C Bombarder for 15 seconds..."
$bombard = Start-Process -FilePath ".\bombard.exe" -ArgumentList "8080" -PassThru -NoNewWindow
Start-Sleep -Seconds 15
Stop-Process -Id $bombard.Id -Force -ErrorAction SilentlyContinue
Stop-Process -Id $goSafeProcess.Id -Force
Start-Sleep -Seconds 2

Write-Host "`n==========================================" -ForegroundColor Yellow
Write-Host "    BENCHMARKING GO UNSAFE (PORT 8082)    " -ForegroundColor Yellow
Write-Host "==========================================" -ForegroundColor Yellow
$goUnsafeProcess = Start-Process -FilePath ".\go-server-unsafe.exe" -PassThru -NoNewWindow
Start-Sleep -Seconds 2

Write-Host "Firing C Bombarder for 15 seconds..."
$bombard = Start-Process -FilePath ".\bombard.exe" -ArgumentList "8082" -PassThru -NoNewWindow
Start-Sleep -Seconds 15
Stop-Process -Id $bombard.Id -Force -ErrorAction SilentlyContinue
Stop-Process -Id $goUnsafeProcess.Id -Force
Start-Sleep -Seconds 2

Write-Host "`n==========================================" -ForegroundColor Green
Write-Host "    BENCHMARKING NETTY SERVER (PORT 8081) " -ForegroundColor Green
Write-Host "==========================================" -ForegroundColor Green
$nettyProcess = Start-Process -FilePath "java" -ArgumentList "-jar target\netty-echo-1.0-SNAPSHOT.jar" -PassThru -NoNewWindow
Start-Sleep -Seconds 2

Write-Host "Firing C Bombarder for 15 seconds..."
$bombard = Start-Process -FilePath ".\bombard.exe" -ArgumentList "8081" -PassThru -NoNewWindow
Start-Sleep -Seconds 15
Stop-Process -Id $bombard.Id -Force -ErrorAction SilentlyContinue
Stop-Process -Id $nettyProcess.Id -Force
Start-Sleep -Seconds 2

Write-Host "`n==========================================" -ForegroundColor Magenta
Write-Host "    BENCHMARKING C# IDIOMATIC (PORT 8083) " -ForegroundColor Magenta
Write-Host "==========================================" -ForegroundColor Magenta
$csharpSafeProcess = Start-Process -FilePath ".\bin_safe\csharp_safe.exe" -PassThru -NoNewWindow
Start-Sleep -Seconds 2

Write-Host "Firing C Bombarder for 15 seconds..."
$bombard = Start-Process -FilePath ".\bombard.exe" -ArgumentList "8083" -PassThru -NoNewWindow
Start-Sleep -Seconds 15
Stop-Process -Id $bombard.Id -Force -ErrorAction SilentlyContinue
Stop-Process -Id $csharpSafeProcess.Id -Force
Start-Sleep -Seconds 2

Write-Host "`n==========================================" -ForegroundColor Red
Write-Host "  BENCHMARKING C# FRANKENSTEIN (PORT 8084)" -ForegroundColor Red
Write-Host "==========================================" -ForegroundColor Red
$csharpFrankProcess = Start-Process -FilePath ".\bin_frank\csharp_frankenstein.exe" -PassThru -NoNewWindow
Start-Sleep -Seconds 2

Write-Host "Firing C Bombarder for 15 seconds..."
$bombard = Start-Process -FilePath ".\bombard.exe" -ArgumentList "8084" -PassThru -NoNewWindow
Start-Sleep -Seconds 15
Stop-Process -Id $bombard.Id -Force -ErrorAction SilentlyContinue
Stop-Process -Id $csharpFrankProcess.Id -Force

Write-Host "`n✅ Benchmarks Complete!" -ForegroundColor Cyan