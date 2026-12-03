#!/bin/bash
set -euo pipefail

export DOTNET_ROOT="${DOTNET_ROOT:-$HOME/.dotnet}"
export PATH="$DOTNET_ROOT:$PATH"
export DOTNET_CLI_HOME="${DOTNET_CLI_HOME:-/tmp/dotnet_home}"
export DOTNET_SKIP_FIRST_TIME_EXPERIENCE=1
export DOTNET_NOLOGO=1
mkdir -p "$DOTNET_CLI_HOME"

DURATION="${1:-2}"
CONCURRENCY="${2:-64}"
RUNS="${3:-3}"
RAW_DURATION="${4:-8}"

JSONL_OUT="/tmp/spmc_multirun.jsonl"
RAW_OUT="/tmp/raw_multirun.txt"
rm -f "$JSONL_OUT" "$RAW_OUT"

ACTIVE_PID=""
cleanup() {
    if [ -n "$ACTIVE_PID" ]; then
        kill "$ACTIVE_PID" 2>/dev/null || true
        wait "$ACTIVE_PID" 2>/dev/null || true
    fi
}
trap cleanup EXIT INT TERM

echo "=========================================================="
echo "  BUILDING ALL SERVERS & MULTI-PROTOCOL BENCHMARK CLIENT  "
echo "=========================================================="
dotnet build csharp_kestrel_oop/csharp_kestrel_oop.csproj -c Release -v q
dotnet build csharp_kestrel_native/csharp_kestrel_native.csproj -c Release -v q
dotnet build csharp_httpsys_oop/csharp_httpsys_oop.csproj -c Release -v q
dotnet build csharp_httpsys_native/csharp_httpsys_native.csproj -c Release -v q
dotnet build bench_client/bench_client.csproj -c Release -v q
mvn -o -f kotlin_servers/pom.xml -Dmaven.repo.local=.m2_cache package -q

OS_KERNEL="$(uname -s 2>/dev/null || echo Linux)"
IS_WINDOWS_HOST=0
if [[ "$OS_KERNEL" == MINGW* || "$OS_KERNEL" == MSYS* || "$OS_KERNEL" == CYGWIN* ]]; then
    IS_WINDOWS_HOST=1
else
    IS_WINDOWS_HOST=0
    echo "[OS Check] Non-Windows OS detected ($OS_KERNEL): C# HTTP.sys OOP & NativeAlloc will be skipped."
fi

CLIENT="./bench_client/bin/Release/net10.0/bench_client"
JAR="kotlin_servers/target/kotlin-netty-benchmark-1.0-SNAPSHOT.jar"

wait_for_port() {
    local PORT="$1"
    for _ in $(seq 1 40); do
        if python3 -c "import socket; s=socket.socket(); s.settimeout(0.2); s.connect(('127.0.0.1', $PORT)); s.close()" 2>/dev/null; then
            return 0
        fi
        sleep 0.15
    done
    return 1
}

run_spmc_server() {
    local NAME="$1" P1="$2" P2="$3" P3="$4" LOG="$5"
    shift 5
    "$@" >"$LOG" 2>&1 &
    ACTIVE_PID=$!
    wait_for_port "$P1" || { echo "Server $NAME failed to bind :$P1"; cat "$LOG"; kill "$ACTIVE_PID" 2>/dev/null || true; ACTIVE_PID=""; return 1; }
    "$CLIENT" stress "$NAME" "$P1" "$P2" "$P3" "$DURATION" "$CONCURRENCY" "$JSONL_OUT"
    kill "$ACTIVE_PID" 2>/dev/null || true
    wait "$ACTIVE_PID" 2>/dev/null || true
    ACTIVE_PID=""
    local PEAK_PROD
    PEAK_PROD=$({ grep -oE 'SPMC Prod: [0-9]+' "$LOG" || true; } | awk '{print $3}' | sort -nr | head -n 1)
    echo "{\"server\":\"$NAME\",\"workload\":\"SPMC Single-Producer Peak\",\"rate\":${PEAK_PROD:-0},\"unit\":\"msg/s\",\"mbps\":0,\"errors\":0}" >> "$JSONL_OUT"
    sleep 2
}

run_raw_server() {
    local NAME="$1" PORT="$2" LOG="$3"
    shift 3
    "$@" >"$LOG" 2>&1 &
    ACTIVE_PID=$!
    wait_for_port "$PORT" || { echo "Raw server $NAME failed to bind :$PORT"; cat "$LOG"; exit 1; }
    timeout "${RAW_DURATION}s" ./bombard "$PORT" >/dev/null 2>&1 || true
    kill "$ACTIVE_PID" 2>/dev/null || true
    wait "$ACTIVE_PID" 2>/dev/null || true
    ACTIVE_PID=""
    rm -f /tmp/go_io_*.tmp /tmp/netty_io_*.tmp /tmp/csharp_io_*.tmp 2>/dev/null || true
    local STATS
    STATS=$({ grep -oE 'Throughput: [0-9]+' "$LOG" || true; } | awk '$2 > 1000 {sum+=$2; cnt++; if($2>max)max=$2} END {if(cnt>0) printf "%.0f %.0f", max, sum/cnt; else print "0 0"}')
    local ERRS
    ERRS=$({ grep -oE 'Total Errors: [0-9]+' "$LOG" || true; } | tail -n 1 | awk '{print $3}')
    echo "$NAME|$STATS|${ERRS:-0}" >> "$RAW_OUT"
    sleep 2
}

SPMC_NAMES=(
    "C# Kestrel OOP"
    "C# Kestrel NativeAlloc"
    "Kotlin Netty Port"
    "Kotlin Performant"
    "Java Netty SPMC"
    "Go SPMC Safe"
    "Go SPMC Unsafe"
    "C# HTTP.sys OOP"
    "C# HTTP.sys NativeAlloc"
)

run_spmc_by_idx() {
    local IDX="$1" ROUND="$2"
    case "$IDX" in
        0) run_spmc_server "C# Kestrel OOP" 9081 9181 9441 "/tmp/r${ROUND}_cs_oop.log" ./csharp_kestrel_oop/bin/Release/net10.0/csharp_kestrel_oop 9081 9181 9441 ;;
        1) run_spmc_server "C# Kestrel NativeAlloc" 9082 9182 9442 "/tmp/r${ROUND}_cs_native.log" ./csharp_kestrel_native/bin/Release/net10.0/csharp_kestrel_native 9082 9182 9442 ;;
        2) run_spmc_server "Kotlin Netty Port" 9083 9183 9443 "/tmp/r${ROUND}_kt_port.log" java -Xms512m -Xmx2g -cp "$JAR" com.example.port.KotlinNettyPortServer 9083 9183 9443 ;;
        3) run_spmc_server "Kotlin Performant" 9084 9184 9444 "/tmp/r${ROUND}_kt_perf.log" java -Xms512m -Xmx2g -cp "$JAR" com.example.perf.KotlinPerformantServer 9084 9184 9444 ;;
        4) run_spmc_server "Java Netty SPMC" 9085 9185 9445 "/tmp/r${ROUND}_java_spmc.log" java -Xms512m -Xmx2g -cp "$JAR" com.example.java.JavaNettySpmcServer 9085 9185 9445 ;;
        5) run_spmc_server "Go SPMC Safe" 9086 9186 9446 "/tmp/r${ROUND}_go_safe.log" ./go-spmc-safe 9086 9186 9446 ;;
        6) run_spmc_server "Go SPMC Unsafe" 9087 9187 9447 "/tmp/r${ROUND}_go_unsafe.log" ./go-spmc-unsafe 9087 9187 9447 ;;
        7)
            if [ "$IS_WINDOWS_HOST" -eq 1 ]; then
                run_spmc_server "C# HTTP.sys OOP" 9088 0 9448 "/tmp/r${ROUND}_cs_httpsys_oop.log" ./csharp_httpsys_oop/bin/Release/net10.0/csharp_httpsys_oop 9088 9448 || echo "  [SKIP] C# HTTP.sys OOP failed to bind (needs Windows Admin/URLACL)."
            else
                echo "  [SKIP] C# HTTP.sys OOP (Round $ROUND): HTTP.sys is Windows-only ($OS_KERNEL)."
            fi
            ;;
        8)
            if [ "$IS_WINDOWS_HOST" -eq 1 ]; then
                run_spmc_server "C# HTTP.sys NativeAlloc" 9089 0 9449 "/tmp/r${ROUND}_cs_httpsys_native.log" ./csharp_httpsys_native/bin/Release/net10.0/csharp_httpsys_native 9089 9449 || echo "  [SKIP] C# HTTP.sys NativeAlloc failed to bind (needs Windows Admin/URLACL)."
            else
                echo "  [SKIP] C# HTTP.sys NativeAlloc (Round $ROUND): HTTP.sys is Windows-only ($OS_KERNEL)."
            fi
            ;;
    esac
}

run_raw_by_idx() {
    local IDX="$1" ROUND="$2"
    case "$IDX" in
        0) run_raw_server "Go Safe" 8080 "/tmp/r${ROUND}_raw_go_safe.log" ./go-server-safe ;;
        1) run_raw_server "Go Unsafe" 8082 "/tmp/r${ROUND}_raw_go_unsafe.log" ./go-server-unsafe ;;
        2) run_raw_server "Java 21 Netty" 8081 "/tmp/r${ROUND}_raw_java.log" java -jar target/netty-echo-1.0-SNAPSHOT.jar ;;
        3) run_raw_server "C# Idiomatic" 8083 "/tmp/r${ROUND}_raw_cs_safe.log" ./bin_safe/csharp_safe ;;
        4) run_raw_server "C# Frankenstein" 8084 "/tmp/r${ROUND}_raw_cs_frank.log" ./bin_frank/csharp_frankenstein ;;
    esac
}

for ROUND in $(seq 1 "$RUNS"); do
    echo ""
    echo "##########################################################"
    echo "  ROUND $ROUND / $RUNS (Rotated Server Order)             "
    echo "##########################################################"
    for OFFSET in 0 1 2 3 4 5 6 7 8; do
        IDX=$(( (OFFSET + ROUND - 1) % 9 ))
        run_spmc_by_idx "$IDX" "$ROUND"
    done
    for OFFSET in 0 1 2 3 4; do
        IDX=$(( (OFFSET + ROUND - 1) % 5 ))
        run_raw_by_idx "$IDX" "$ROUND"
    done
done

echo ""
echo "ALL $RUNS ROUNDS COMPLETE. Results saved to $JSONL_OUT and $RAW_OUT"
python3 "$(dirname "$0")/print_results.py" "$JSONL_OUT" "$RAW_OUT" || true
