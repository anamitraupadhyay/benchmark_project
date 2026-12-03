# Linux Cross-Language Server & Multi-Protocol SPMC Benchmark Report

**Date:** December 3, 2026  
**OS Environment:** Ubuntu Linux 22.04 (`Linux 6.8.0-149-generic`, `x86_64`, `Intel(R) Core(TM) i5-8400 CPU @ 2.80GHz`, 6 cores / 6 threads)  
**Runtimes & Toolchains:** `.NET SDK 11.0.100` (targeting `net10.0` / ASP.NET Core Kestrel `10.0.15`), `OpenJDK 21.0.13.1`, `Kotlin 2.1.10`, `Netty 4.1.118.Final`, `Go` (`go-spmc-safe`, `go-spmc-unsafe`, `go-server-safe`, `go-server-unsafe`), `gcc` (`bombard.c`).

---

## 1. Executive Summary & Terminal Benchmark Tables

All **14 server variants** (9 multi-protocol SPMC servers across **C# [Kestrel & Windows HTTP.sys], Kotlin, Java, Go** + 5 original raw-TCP + disk-I/O baseline servers across **Go, Java, C#**) are integrated into [run_multiserver_benchmark.sh](file:///home/vadmin/Downloads/benchmark_project/run_multiserver_benchmark.sh), [setup_and_run.sh](file:///home/vadmin/Downloads/benchmark_project/setup_and_run.sh), [setup_and_run.ps1](file:///home/vadmin/Downloads/benchmark_project/setup_and_run.ps1), and [print_results.py](file:///home/vadmin/Downloads/benchmark_project/print_results.py). On Linux (`uname -s`), the two Windows-only kernel-mode `HTTP.sys` servers are explicitly skipped via `if / else` OS guards (`Win-only`), while all 12 cross-platform/Linux servers were benchmarked across **3 rotated rounds** (`duration = 2s` per SPMC workload, `concurrency = 64`; `8s` per baseline raw-TCP target with `bombard`, `500` threads).

> **Which parameter matters most for sustained video / media transfer?**  
> Watch the **sustained bandwidth in `MB/s`** (shown in parentheses alongside `frm/s` on all `stream`, `continuous`, `ServerStream`, `ClientStream`, and `BidiStream` rows below). Unary `req/s` and `pull` rows reflect small request-reply latency/framing overhead, whereas sustained video delivery depends on long-lived streaming throughput (`MB/s`).

```text
Multi-Protocol SPMC Averages (3-Run Rotated Mean; Sustained Bandwidth in MB/s for Video/Stream Rows)
 Protocol Workload             │                C# Kestrel OOP │        C# Kestrel NativeAlloc │ C# HTTP.sys OOP │ C# HTTP.sys NativeAlloc │             Kotlin Netty Port │             Kotlin Performant │               Java Netty SPMC │                  Go SPMC Safe │                Go SPMC Unsafe 
───────────────────────────────┼───────────────────────────────┼───────────────────────────────┼─────────────────┼─────────────────────────┼───────────────────────────────┼───────────────────────────────┼───────────────────────────────┼───────────────────────────────┼───────────────────────────────
 HTTP/1.1 (cleartext)          │                  46,083 req/s │                  57,036 req/s │        Win-only │                Win-only │                  24,180 req/s │                  40,489 req/s │                  24,272 req/s │                  58,633 req/s │                  55,626 req/s 
 HTTP/1.1 (TLS)                │                  43,818 req/s │                  44,195 req/s │        Win-only │                Win-only │                  17,232 req/s │                  21,724 req/s │                  18,628 req/s │                  62,794 req/s │                  56,432 req/s 
 HTTP/2 (h2c)                  │                 140,946 req/s │                 139,345 req/s │        Win-only │                Win-only │                  20,356 req/s │                  66,452 req/s │                  17,717 req/s │                  53,976 req/s │                  51,906 req/s 
 HTTP/2 (TLS h2)               │                 122,554 req/s │                 112,304 req/s │        Win-only │                Win-only │                  23,234 req/s │                  99,650 req/s │                  24,351 req/s │                  49,983 req/s │                  49,051 req/s 
 HTTP/3 (QUIC)                 │                  25,228 req/s │                  27,546 req/s │        Win-only │                Win-only │                   5,580 req/s │                  14,578 req/s │                   5,767 req/s │                  34,187 req/s │                  30,508 req/s 
 HTTP/1.1 (cleartext stream)   │ 35,827,181 frm/s (2,187 MB/s) │ 44,429,378 frm/s (2,712 MB/s) │        Win-only │                Win-only │ 33,794,846 frm/s (2,063 MB/s) │ 35,821,013 frm/s (2,186 MB/s) │ 32,180,186 frm/s (1,964 MB/s) │ 58,440,929 frm/s (3,567 MB/s) │ 54,601,052 frm/s (3,333 MB/s) 
 HTTP/2 (h2c stream)           │ 23,724,154 frm/s (1,448 MB/s) │ 27,290,812 frm/s (1,666 MB/s) │        Win-only │                Win-only │   15,513,502 frm/s (947 MB/s) │    4,233,374 frm/s (258 MB/s) │   15,244,589 frm/s (930 MB/s) │ 33,693,068 frm/s (2,056 MB/s) │ 32,957,937 frm/s (2,012 MB/s) 
 HTTP/2 (TLS h2 stream)        │   14,827,762 frm/s (905 MB/s) │   15,384,347 frm/s (939 MB/s) │        Win-only │                Win-only │    8,976,350 frm/s (548 MB/s) │    3,975,027 frm/s (243 MB/s) │   10,507,395 frm/s (641 MB/s) │ 22,132,640 frm/s (1,351 MB/s) │ 22,003,020 frm/s (1,343 MB/s) 
 HTTP/3 (QUIC stream)          │    8,648,826 frm/s (528 MB/s) │    9,840,713 frm/s (601 MB/s) │        Win-only │                Win-only │    1,769,349 frm/s (108 MB/s) │    2,158,026 frm/s (132 MB/s) │    1,824,596 frm/s (111 MB/s) │   10,660,196 frm/s (651 MB/s) │   10,509,100 frm/s (641 MB/s) 
 WebSocket (ws:// pull)        │                  97,344 frm/s │                  98,663 frm/s │        Win-only │                Win-only │                  78,842 frm/s │                  97,681 frm/s │                  79,074 frm/s │                 106,130 frm/s │                  92,766 frm/s 
 WebSocket (ws:// continuous)  │ 36,288,179 frm/s (2,215 MB/s) │ 34,384,537 frm/s (2,099 MB/s) │        Win-only │                Win-only │ 42,935,778 frm/s (2,621 MB/s) │ 37,684,232 frm/s (2,300 MB/s) │ 41,870,819 frm/s (2,556 MB/s) │ 27,199,394 frm/s (1,660 MB/s) │ 27,207,615 frm/s (1,661 MB/s) 
 WebSocket (wss:// continuous) │ 16,734,825 frm/s (1,021 MB/s) │   16,338,168 frm/s (997 MB/s) │        Win-only │                Win-only │ 24,791,382 frm/s (1,513 MB/s) │ 23,051,003 frm/s (1,407 MB/s) │ 23,779,287 frm/s (1,451 MB/s) │ 18,641,470 frm/s (1,138 MB/s) │ 20,002,386 frm/s (1,221 MB/s) 
 WebTransport (H3 bidi pull)   │                  36,823 frm/s │                  33,727 frm/s │        Win-only │                Win-only │                  27,405 frm/s │                  46,460 frm/s │                  26,433 frm/s │                  48,358 frm/s │                  46,958 frm/s 
 WebTransport (H3 continuous)  │    4,764,668 frm/s (291 MB/s) │    5,670,248 frm/s (346 MB/s) │        Win-only │                Win-only │     1,177,231 frm/s (72 MB/s) │    1,726,528 frm/s (105 MB/s) │       757,551 frm/s (46 MB/s) │    5,702,263 frm/s (348 MB/s) │    5,941,581 frm/s (363 MB/s) 
 gRPC Unary (just info)        │                 124,989 req/s │                 141,035 req/s │        Win-only │                Win-only │                  56,684 req/s │                 111,234 req/s │                  50,119 req/s │                  39,260 req/s │                  31,940 req/s 
 gRPC ServerStream (1-way)     │ 19,034,709 frm/s (1,253 MB/s) │ 26,134,276 frm/s (1,720 MB/s) │        Win-only │                Win-only │ 21,118,745 frm/s (1,390 MB/s) │   10,966,767 frm/s (722 MB/s) │ 21,032,656 frm/s (1,384 MB/s) │ 16,915,152 frm/s (1,113 MB/s) │ 18,554,778 frm/s (1,221 MB/s) 
 gRPC ClientStream (1-way)     │ 21,604,292 frm/s (1,422 MB/s) │ 21,772,038 frm/s (1,433 MB/s) │        Win-only │                Win-only │ 19,920,993 frm/s (1,311 MB/s) │ 20,531,672 frm/s (1,351 MB/s) │ 21,300,351 frm/s (1,402 MB/s) │ 17,336,108 frm/s (1,141 MB/s) │ 16,326,437 frm/s (1,074 MB/s) 
 gRPC BidiStream (2-way)       │ 20,731,029 frm/s (1,364 MB/s) │ 23,887,678 frm/s (1,572 MB/s) │        Win-only │                Win-only │ 26,509,386 frm/s (1,744 MB/s) │ 18,514,465 frm/s (1,218 MB/s) │ 26,529,879 frm/s (1,746 MB/s) │ 21,451,264 frm/s (1,412 MB/s) │ 21,147,653 frm/s (1,392 MB/s) 
 SPMC Single-Producer Peak     │              27,786,181 msg/s │              32,203,545 msg/s │        Win-only │                Win-only │              18,226,746 msg/s │              26,288,824 msg/s │              20,354,802 msg/s │              12,599,935 msg/s │              13,308,889 msg/s 

Baseline Raw-TCP + Disk I/O Averages (500-Thread bombard.c)
 Server (Language) │ Avg Peak RPS │ Avg Sustained RPS │ Total Errors 
───────────────────┼──────────────┼───────────────────┼──────────────
 Go Safe           │ 27,053 req/s │      20,286 req/s │            0 
 Go Unsafe         │ 24,648 req/s │      19,815 req/s │            0 
 Java 21 Netty     │ 28,638 req/s │      19,445 req/s │            0 
 C# Idiomatic      │ 22,609 req/s │      19,892 req/s │            0 
 C# Frankenstein   │ 16,955 req/s │      14,557 req/s │            0 
```

### Verification & Error Accounting
- **Pre-benchmark functional verification (`bench_client verify`):** All **7 SPMC servers passed 13/13 checks** (HTTP/1.1 cleartext, HTTP/1.1 continuous stream, HTTP/1.1 TLS, HTTP/2 `h2c`, HTTP/2 `h2`, HTTP/3 QUIC, WebSocket `ws://`, WebSocket `wss://`, WebTransport H3 Extended CONNECT, gRPC Unary, gRPC ServerStream, gRPC ClientStream, gRPC BidiStream).
- **3-round stress error counts:** `393` of `399` SPMC records had `errors = 0`. `Kotlin Netty Port`, `Kotlin Performant`, `Java Netty SPMC`, `Go SPMC Safe`, and `Go SPMC Unsafe` recorded **`0` errors across every protocol and round**. `C# Kestrel OOP` and `C# Kestrel NativeAlloc` recorded `9` total errors across `6` WebTransport runs (`1–2` transient `MsQuic` stream/disconnect errors per run out of millions of frames). All `15` raw-TCP `bombard.c` runs completed with `Total Errors = 0`.

---

## 2. Architecture Matrix (Strictly Separated Implementations)

Each language paradigm is intentionally kept separate rather than intermingled:

| Server Variant | Ports (H1+WS / h2c / TLS+QUIC) | Core Architecture & Memory Strategy |
| --- | :---: | --- |
| **C# Kestrel OOP** | `9081 / 9181 / 9441` | Idiomatic ASP.NET Core Kestrel (`ISpmcBuffer`, `IServerMetrics`, `ArrayPool<byte>.Shared`, DI protocol handlers, `Task` async/await). [Program.cs](file:///home/vadmin/Downloads/benchmark_project/csharp_kestrel_oop/Program.cs) |
| **C# Kestrel NativeAlloc** | `9082 / 9182 / 9442` | `AllowUnsafeBlocks`, `NativeMemory.AlignedAlloc` (128B cache-line isolated SPMC slots + 64B-aligned unmanaged metrics), `NativeMemorySlab : MemoryManager<byte>`, zero-GC `PipeWriter.GetSpan` & `Utf8.TryWrite`. [Program.cs](file:///home/vadmin/Downloads/benchmark_project/csharp_kestrel_native/Program.cs) |
| **C# HTTP.sys OOP** *(Win-only)* | `9088 / - / 9448` | Windows kernel `http.sys` driver (`UnsafePreferInlineScheduling = true`, `EnableKernelResponseBuffering = true`, `MaxAccepts = max(128, CPU*16)`, `RequestQueueLimit = 10000`) + idiomatic managed `ISpmcBuffer` / DI handlers / `ArrayPool<byte>.Shared` + explicit `if (!OperatingSystem.IsWindows())` guard. [Program.cs](file:///home/vadmin/Downloads/benchmark_project/csharp_httpsys_oop/Program.cs) |
| **C# HTTP.sys NativeAlloc** *(Win-only)* | `9089 / - / 9449` | Windows kernel `http.sys` driver (`UnsafePreferInlineScheduling = true`, `EnableKernelResponseBuffering = true`, `MaxAccepts`, `ThrowWriteExceptions = false`) + `AllowUnsafeBlocks` / `TieredPGO` / `SustainedLowLatency` GC / 128B cache-line off-heap `NativeSpmcRingBuffer` / zero-GC `PipeWriter.GetSpan` + explicit `if (!OperatingSystem.IsWindows())` guard. [Program.cs](file:///home/vadmin/Downloads/benchmark_project/csharp_httpsys_native/Program.cs) |
| **Kotlin Netty Port** | `9083 / 9183 / 9443` | Direct Kotlin port of `NettyEchoServer.java`: `NioEventLoopGroup`, Project Loom Virtual Threads, `ManagedKotlinSpmcBuffer`. [KotlinNettyPortServer.kt](file:///home/vadmin/Downloads/benchmark_project/kotlin_servers/src/main/kotlin/com/example/port/KotlinNettyPortServer.kt) |
| **Kotlin Performant** | `9084 / 9184 / 9444` | Linux `EpollEventLoopGroup`, `SO_REUSEPORT` (TCP & 6-socket UDP/QUIC), `PooledByteBufAllocator.DEFAULT`, `DirectOffHeapSpmcBuffer` (128B stride `ByteBuffer.allocateDirect` + `VarHandle`), inline EventLoop execution, zero-child-channel H2. [KotlinPerformantServer.kt](file:///home/vadmin/Downloads/benchmark_project/kotlin_servers/src/main/kotlin/com/example/perf/KotlinPerformantServer.kt) |
| **Java Netty SPMC** | `9085 / 9185 / 9445` | Normal Java 21 + Netty (`NioEventLoopGroup` + Project Loom Virtual Threads + `JavaSpmcRingBuffer` using `AtomicLongArray` & `VarHandle.fullFence()`). [JavaNettySpmcServer.java](file:///home/vadmin/Downloads/benchmark_project/kotlin_servers/src/main/java/com/example/java/JavaNettySpmcServer.java) |
| **Go SPMC Safe** | `9086 / 9186 / 9446` | Idiomatic safe Go `[65536]safeSlot`, `net/http` + `h2c` + `coder/websocket` + `quic-go/http3` (`NewRawServerConn` + explicit WebTransport `0x41` stream muxing). [cmd/safe/main.go](file:///home/vadmin/Downloads/benchmark_project/go_spmc/cmd/safe/main.go) |
| **Go SPMC Unsafe** | `9087 / 9187 / 9447` | `syscall.Mmap` 128B cache-line off-heap SPMC + `unsafe.Pointer` copies + `sync.Pool` slabs + `SO_REUSEPORT` TCP/UDP listeners. [cmd/unsafe/main.go](file:///home/vadmin/Downloads/benchmark_project/go_spmc/cmd/unsafe/main.go) |

### Supported Protocol Endpoints
- `GET /spmc` (HTTP/1.1 cleartext & TLS, HTTP/2 `h2c` & `h2`, HTTP/3 QUIC): Latest 64-byte SPMC frame.
- `GET /spmc/stream?mode=continuous` (HTTP/1.1, HTTP/2 `h2c` & `h2`, HTTP/3 QUIC): Continuous zero-stall SPMC firehose stream.
- `WS /ws` & `WSS /ws`: Pull mode (`?mode=pull` or request-reply) and continuous SPMC stream mode (`?mode=stream`).
- `WebTransport /wt`: HTTP/3 Extended `CONNECT` (`:protocol = webtransport`), bidirectional `0x41` streams in pull and `STREAM` continuous modes.
- **gRPC (over HTTP/2 `h2c`):**
  - `/spmc.SpmcService/Unary` (1 request -> 1 length-prefixed 69B response, "just info")
  - `/spmc.SpmcService/ServerStream` (1 request -> continuous SPMC gRPC frame stream)
  - `/spmc.SpmcService/ClientStream` (continuous client-pushed gRPC frames -> 1 acked SPMC response)
  - `/spmc.SpmcService/BidiStream` (simultaneous client-pushed & server-pushed gRPC streams)

---

## 3. Key Findings & Takeaways

1. **Continuous Streaming Video / Media (`MB/s`):**
   - **`Go SPMC Safe` & `Go SPMC Unsafe` dominated raw HTTP streaming**, reaching **`3,567 MB/s`** on HTTP/1.1 cleartext stream (`58.44M frm/s`), **`2,056 MB/s`** on HTTP/2 `h2c` stream, **`1,351 MB/s`** on HTTP/2 TLS stream, and **`651 MB/s`** on HTTP/3 QUIC stream (with `Go SPMC Unsafe` leading WebTransport continuous at **`363 MB/s`**).
   - **Netty (`Kotlin Netty Port` & `Java Netty SPMC`) led WebSocket firehose throughput**, hitting **`2,621 MB/s`** (`42.94M frm/s`) on `ws://` and **`1,513 MB/s`** (`24.79M frm/s`) on `wss://` because Netty's direct `ByteBuf` WebSocket frame encoder pipelines contiguous 64-frame batches with minimal syscall overhead.
2. **gRPC across All 4 Transfer Modes (HTTP/2 `h2c`):**
   - **Unary (`just info`):** Kestrel (`C# Kestrel NativeAlloc`: **`141,035 req/s`**, `C# Kestrel OOP`: **`124,989 req/s`**) and **`Kotlin Performant`** (**`111,234 req/s`**) substantially outperformed `net/http` + `x/net/http2` Go (`39k / 32k req/s`) and standard NIO Netty (`50k / 57k req/s`) on multiplexed HTTP/2 RPC dispatch.
   - **Streaming gRPC (`ServerStream`, `ClientStream`, `BidiStream`):** **`C# Kestrel NativeAlloc`** led 1-way `ServerStream` (**`1,720 MB/s`**, `26.13M frm/s`) and `ClientStream` (**`1,433 MB/s`**, `21.77M frm/s`), while **`Java Netty SPMC`** (**`1,746 MB/s`**, `26.53M frm/s`) and **`Kotlin Netty Port`** (**`1,744 MB/s`**, `26.51M frm/s`) led full-duplex **`BidiStream`**.
3. **Lock-Free SPMC Producer Throughput:**
   - **`C# Kestrel NativeAlloc`** achieved the highest isolated single-producer SPMC write rate at **`32,203,545 msg/s`**, aided by 128-byte cache-line stride isolation via `NativeMemory.AlignedAlloc` and 64-byte aligned unmanaged counters.
4. **Cross-Platform Automation:**
   - [setup_and_run.sh](file:///home/vadmin/Downloads/benchmark_project/setup_and_run.sh) (Linux) and [setup_and_run.ps1](file:///home/vadmin/Downloads/benchmark_project/setup_and_run.ps1) (Windows) automatically check/install `.NET 10`, `Java 21`, `Maven`, `Go`, `gcc`, and `Python 3`, compile all 12 servers plus [bench_client](file:///home/vadmin/Downloads/benchmark_project/bench_client/Program.cs), run the rotated multi-round suite, and print the terminal summary tables.
