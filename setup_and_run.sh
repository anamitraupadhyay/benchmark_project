#!/usr/bin/env bash
set -euo pipefail

# Cross-distro Linux bootstrapper + multi-round benchmark runner.
# Automatically checks for and installs/downloads missing toolchains:
#   dotnet (10.0), java (21+), mvn, go, gcc, openssl, python3, libmsquic
# Usage: ./setup_and_run.sh [durationSec=2] [concurrency=64] [runs=3] [rawDurationSec=8]

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TOOLS_DIR="${TOOLS_DIR:-$HOME/.bench_tools}"
mkdir -p "$TOOLS_DIR"

DURATION="${1:-2}"
CONCURRENCY="${2:-64}"
RUNS="${3:-3}"
RAW_DURATION="${4:-8}"

log() { printf '[setup_and_run] %s\n' "$*"; }

install_pkg() {
    local pkgs=("$@")
    if command -v apt-get >/dev/null 2>&1; then
        sudo apt-get update -qq && sudo apt-get install -y -qq "${pkgs[@]}"
    elif command -v dnf >/dev/null 2>&1; then
        sudo dnf install -y -q "${pkgs[@]}"
    elif command -v pacman >/dev/null 2>&1; then
        sudo pacman -Sy --noconfirm "${pkgs[@]}"
    else
        log "No supported system package manager found; please install: ${pkgs[*]}"
        return 1
    fi
}

# 1. Basic native tools: curl, tar, unzip, gcc, openssl, python3
for bin in curl tar openssl python3; do
    if ! command -v "$bin" >/dev/null 2>&1; then
        log "Installing missing tool: $bin"
        install_pkg "$bin"
    fi
done
if ! command -v gcc >/dev/null 2>&1 && ! command -v clang >/dev/null 2>&1; then
    log "Installing gcc..."
    install_pkg gcc build-essential || install_pkg gcc
fi

# 2. .NET SDK 10.0
export DOTNET_ROOT="${DOTNET_ROOT:-$HOME/.dotnet}"
export PATH="$DOTNET_ROOT:$PATH"
if ! command -v dotnet >/dev/null 2>&1 || ! dotnet --list-sdks 2>/dev/null | grep -qE '^(10|11)\.'; then
    log "Installing .NET 10.0 SDK into $DOTNET_ROOT..."
    curl -sSL https://dot.net/v1/dotnet-install.sh -o "$TOOLS_DIR/dotnet-install.sh"
    chmod +x "$TOOLS_DIR/dotnet-install.sh"
    "$TOOLS_DIR/dotnet-install.sh" --channel 10.0 --install-dir "$DOTNET_ROOT"
fi

# 3. libmsquic for HTTP/3 QUIC on Linux
if ! ldconfig -p 2>/dev/null | grep -q libmsquic && [ ! -f /usr/lib/x86_64-linux-gnu/libmsquic.so.2 ]; then
    log "Checking/installing libmsquic for HTTP/3 QUIC..."
    if command -v apt-get >/dev/null 2>&1; then
        if ! sudo apt-get install -y -qq libmsquic 2>/dev/null; then
            . /etc/os-release || true
            curl -sSL "https://packages.microsoft.com/config/${ID:-ubuntu}/${VERSION_ID:-22.04}/packages-microsoft-prod.deb" -o "$TOOLS_DIR/ms-prod.deb" && \
                sudo dpkg -i "$TOOLS_DIR/ms-prod.deb" && \
                sudo apt-get update -qq && sudo apt-get install -y -qq libmsquic || true
        fi
    fi
fi

# 4. Java 21 JDK
if ! command -v java >/dev/null 2>&1 || ! java -version 2>&1 | grep -qE '"(21|22|23|24|25)\.'; then
    log "Installing OpenJDK 21..."
    if ! install_pkg openjdk-21-jdk 2>/dev/null; then
        ARCH="$(uname -m)"
        [[ "$ARCH" == "x86_64" ]] && JARCH="x64" || JARCH="aarch64"
        curl -sSL "https://api.adoptium.net/v3/binary/latest/21/ga/linux/${JARCH}/jdk/hotspot/normal/eclipse" -o "$TOOLS_DIR/jdk21.tar.gz"
        mkdir -p "$TOOLS_DIR/jdk21"
        tar -xzf "$TOOLS_DIR/jdk21.tar.gz" -C "$TOOLS_DIR/jdk21" --strip-components=1
        export JAVA_HOME="$TOOLS_DIR/jdk21"
        export PATH="$JAVA_HOME/bin:$PATH"
    fi
fi

# 5. Apache Maven
if ! command -v mvn >/dev/null 2>&1; then
    log "Downloading Apache Maven 3.9.9..."
    curl -sSL "https://archive.apache.org/dist/maven/maven-3/3.9.9/binaries/apache-maven-3.9.9-bin.tar.gz" -o "$TOOLS_DIR/maven.tar.gz"
    mkdir -p "$TOOLS_DIR/maven"
    tar -xzf "$TOOLS_DIR/maven.tar.gz" -C "$TOOLS_DIR/maven" --strip-components=1
    export PATH="$TOOLS_DIR/maven/bin:$PATH"
fi

# 6. Go toolchain (for go_safe.go / go_unsafe.go)
if ! command -v go >/dev/null 2>&1; then
    for cand in /usr/local/go/bin /home/linuxbrew/.linuxbrew/bin /snap/bin; do
        if [ -x "$cand/go" ]; then
            export PATH="$cand:$PATH"
            break
        fi
    done
fi
if ! command -v go >/dev/null 2>&1; then
    log "Downloading Go 1.24.2..."
    ARCH="$(uname -m)"
    [[ "$ARCH" == "x86_64" ]] && GOARCH="amd64" || GOARCH="arm64"
    curl -sSL "https://go.dev/dl/go1.24.2.linux-${GOARCH}.tar.gz" -o "$TOOLS_DIR/go.tar.gz"
    mkdir -p "$TOOLS_DIR/go"
    tar -xzf "$TOOLS_DIR/go.tar.gz" -C "$TOOLS_DIR/go" --strip-components=1
    export PATH="$TOOLS_DIR/go/bin:$PATH"
fi

cd "$ROOT_DIR"

log "Building baseline binaries..."
CC_BIN="gcc"
command -v gcc >/dev/null 2>&1 || CC_BIN="clang"
"$CC_BIN" bombard.c -o bombard -lpthread -O3
go build -o go-server-safe go_safe.go
go build -o go-server-unsafe go_unsafe.go
(cd go_spmc && go build -o ../go-spmc-safe ./cmd/safe && go build -o ../go-spmc-unsafe ./cmd/unsafe)
mvn -q clean package
dotnet publish csharp_safe/csharp_safe.csproj -c Release -o ./bin_safe --nologo -v q
dotnet publish csharp_frankenstein/csharp_frankenstein.csproj -c Release -o ./bin_frank --nologo -v q

log "Ensuring Kotlin + Netty HTTP/3 dependencies and building SPMC servers..."
if [ -d "$ROOT_DIR/.m2_cache" ]; then
    mvn -o -f kotlin_servers/pom.xml -Dmaven.repo.local="$ROOT_DIR/.m2_cache" package -q || \
        mvn -f kotlin_servers/pom.xml -Dmaven.repo.local="$ROOT_DIR/.m2_cache" package -q
else
    mvn -f kotlin_servers/pom.xml package -q
fi

chmod +x "$ROOT_DIR/run_multiserver_benchmark.sh"
"$ROOT_DIR/run_multiserver_benchmark.sh" "$DURATION" "$CONCURRENCY" "$RUNS" "$RAW_DURATION"

log "Aggregating multi-run averages..."
python3 "$ROOT_DIR/print_results.py" /tmp/spmc_multirun.jsonl /tmp/raw_multirun.txt
