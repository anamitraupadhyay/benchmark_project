#!/bin/bash
set -e

echo "=========================================="
echo "    COMPILING BENCHMARK SUITE             "
echo "=========================================="

echo "[1/5] Building C Load Tester..."
gcc bombard.c -o bombard -lpthread -O3

echo "[2/5] Building Go Safe Server..."
go build -o go-server-safe go_safe.go

echo "[3/5] Building Go Unsafe Server..."
go build -o go-server-unsafe go_unsafe.go

echo "[4/5] Building Java Netty Server..."
mvn clean package -q

echo "[5/5] Building C# .NET 10 Servers..."
# Publishing isolates the binaries and avoids the cd directory trap!
dotnet publish csharp_safe/csharp_safe.csproj -c Release -o ./bin_safe
dotnet publish csharp_frankenstein/csharp_frankenstein.csproj -c Release -o ./bin_frank

echo ""
echo "=========================================="
echo "    BENCHMARKING GO SAFE (PORT 8080)      "
echo "=========================================="
./go-server-safe &
GO_SAFE_PID=$!
sleep 2 

echo "Firing C Bombarder for 15 seconds..."
timeout 15s ./bombard 8080 || true

echo "Stopping Go Safe Server..."
kill $GO_SAFE_PID
sleep 2

echo ""
echo "=========================================="
echo "    BENCHMARKING GO UNSAFE (PORT 8082)    "
echo "=========================================="
./go-server-unsafe &
GO_UNSAFE_PID=$!
sleep 2 

echo "Firing C Bombarder for 15 seconds..."
timeout 15s ./bombard 8082 || true

echo "Stopping Go Unsafe Server..."
kill $GO_UNSAFE_PID
sleep 2

echo ""
echo "=========================================="
echo "    BENCHMARKING NETTY SERVER (PORT 8081) "
echo "=========================================="
java -jar target/netty-echo-1.0-SNAPSHOT.jar &
NETTY_PID=$!
sleep 2 

echo "Firing C Bombarder for 15 seconds..."
timeout 15s ./bombard 8081 || true

echo "Stopping Netty Server..."
kill $NETTY_PID
sleep 2

echo ""
echo "=========================================="
echo "    BENCHMARKING C# IDIOMATIC (PORT 8083) "
echo "=========================================="
./bin_safe/csharp_safe &
CSHARP_SAFE_PID=$!
sleep 2

echo "Firing C Bombarder for 15 seconds..."
timeout 15s ./bombard 8083 || true

echo "Stopping C# Idiomatic Server..."
kill $CSHARP_SAFE_PID
sleep 2

echo ""
echo "=========================================="
echo "  BENCHMARKING C# FRANKENSTEIN (PORT 8084)"
echo "=========================================="
./bin_frank/csharp_frankenstein &
CSHARP_FRANK_PID=$!
sleep 2

echo "Firing C Bombarder for 15 seconds..."
timeout 15s ./bombard 8084 || true

echo "Stopping C# Frankenstein Server..."
kill $CSHARP_FRANK_PID

echo ""
echo "✅ Benchmarks Complete!"