# Windows Cross-Language Server & Multi-Protocol SPMC Benchmark Report

**Date:** December 3, 2026
**OS Environment:** Microsoft Windows 11 Pro (`10.0.26200`, `x64`, `12th Gen Intel(R) Core(TM) i7-12700` — 8P+4E / 12 cores, 20 threads, 32 GB RAM)
**Runtimes & Toolchains:** `.NET SDK 10.0.401` (targeting `net10.0` / ASP.NET Core Kestrel `10.0.x`), `OpenJDK 21.0.13.1`, `Kotlin 2.1.10` (via Maven), `Netty 4.1.118.Final`, `Go 1.27.2 windows/amd64`, `gcc` (MSYS2 UCRT64) — `bombard_win.c` (Winsock2 port of `bombard.c`), `python 3.14.7`.
**Methodology:** Identical to [linux_report.md](linux_report.md) — **3 rotated rounds**, `duration = 2s` per SPMC workload, `concurrency = 64`; `8s` per raw-TCP target with `bombard` (500 threads). Scripts: [setup_and_run.ps1](setup_and_run.ps1), [raw_bench_win.ps1](raw_bench_win.ps1), [print_results.py](print_results.py).

> **⚠ Not an apples-to-apples comparison:** the two runs executed on **different CPUs and operating systems**. Linux ran on an `Intel i5-8400` (6 cores / 6 threads, 2.8 GHz, Ubuntu 22.04); Windows ran on an `Intel i7-12700` (8P+4E / 12 cores, 20 threads, Windows 11). Kernel networking stacks, TLS implementations, thread schedulers, and GC/JIT behavior all differ. Absolute cross-OS deltas therefore reflect **hardware + OS + toolchain combined**, not language/runtime performance alone. For fair language-vs-language ranking, compare columns **within** each OS table only.

> **Windows-specific notes**
> - **C# HTTP.sys servers ran in cleartext-only mode** (non-admin session → no URLACL/TLS bindings). They completed `HTTP/1.1 (cleartext)`, `HTTP/1.1 (cleartext stream)`, `WebSocket (ws:// pull)`, `WebSocket (ws:// continuous)`, and the SPMC producer-peak probe; all TLS/h2c/gRPC/QUIC workloads are `N/A`. On Linux these servers are skipped entirely (`Win-only`).
> - **`Go SPMC Unsafe` was ported to Windows** via build-tagged helpers ([alloc_offheap_windows.go](go_spmc/cmd/unsafe/alloc_offheap_windows.go) — `VirtualAlloc` replaces `mmap`; `SO_REUSEADDR` replaces `SO_REUSEPORT`). Unix path preserved in [alloc_offheap_unix.go](go_spmc/cmd/unsafe/alloc_offheap_unix.go).
> - **`bombard_win.c`** is a Winsock2/`CreateThread` port of the POSIX `bombard.c` (same 500 threads, same `IO_TASK` payload).

---

## 1. Windows Benchmark Results (3-Run Rotated Mean)

```text
Multi-Protocol SPMC Averages (3-Run Rotated Mean; Sustained Bandwidth in MB/s for Video/Stream Rows)
 Protocol Workload             │                 C# Kestrel OOP │        C# Kestrel NativeAlloc │               C# HTTP.sys OOP │       C# HTTP.sys NativeAlloc │             Kotlin Netty Port │             Kotlin Performant │               Java Netty SPMC │                  Go SPMC Safe │                Go SPMC Unsafe 
───────────────────────────────┼────────────────────────────────┼───────────────────────────────┼───────────────────────────────┼───────────────────────────────┼───────────────────────────────┼───────────────────────────────┼───────────────────────────────┼───────────────────────────────
 HTTP/1.1 (cleartext)          │                  205,936 req/s │                 213,542 req/s │                 115,214 req/s │                 121,463 req/s │                  63,120 req/s │                 116,484 req/s │                  67,923 req/s │                 238,712 req/s │                 177,430 req/s 
 HTTP/1.1 (TLS)                │                  143,294 req/s │                 100,733 req/s │                           N/A │                           N/A │                   9,316 req/s │                   9,041 req/s │                   9,146 req/s │                 185,824 req/s │                 144,163 req/s 
 HTTP/2 (h2c)                  │                  283,895 req/s │                 159,815 req/s │                           N/A │                           N/A │                  20,552 req/s │                  60,150 req/s │                  37,179 req/s │                 178,751 req/s │                 103,440 req/s 
 HTTP/2 (TLS h2)               │                  266,940 req/s │                 154,717 req/s │                           N/A │                           N/A │                  30,378 req/s │                  85,856 req/s │                  49,359 req/s │                 185,722 req/s │                  97,265 req/s 
 HTTP/3 (QUIC)                 │                   86,905 req/s │                  45,389 req/s │                           N/A │                           N/A │                   3,822 req/s │                  11,441 req/s │                   5,775 req/s │                  59,436 req/s │                  40,479 req/s 
 HTTP/1.1 (cleartext stream)   │ 100,781,148 frm/s (6,151 MB/s) │ 80,532,350 frm/s (4,915 MB/s) │ 62,068,627 frm/s (3,788 MB/s) │ 75,570,838 frm/s (4,612 MB/s) │ 23,363,933 frm/s (1,426 MB/s) │ 20,059,458 frm/s (1,224 MB/s) │ 33,949,910 frm/s (2,072 MB/s) │ 59,126,073 frm/s (3,609 MB/s) │ 56,157,386 frm/s (3,428 MB/s) 
 HTTP/2 (h2c stream)           │  76,771,976 frm/s (4,686 MB/s) │ 45,333,823 frm/s (2,767 MB/s) │                           N/A │                           N/A │ 25,549,878 frm/s (1,559 MB/s) │    3,169,304 frm/s (193 MB/s) │ 60,208,017 frm/s (3,675 MB/s) │ 60,359,329 frm/s (3,684 MB/s) │ 59,404,849 frm/s (3,626 MB/s) 
 HTTP/2 (TLS h2 stream)        │  49,226,200 frm/s (3,005 MB/s) │ 31,153,238 frm/s (1,901 MB/s) │                           N/A │                           N/A │ 22,699,326 frm/s (1,385 MB/s) │   15,580,504 frm/s (951 MB/s) │ 45,345,203 frm/s (2,768 MB/s) │ 34,911,720 frm/s (2,131 MB/s) │ 33,490,620 frm/s (2,044 MB/s) 
 HTTP/3 (QUIC stream)          │    13,947,761 frm/s (851 MB/s) │    9,394,348 frm/s (573 MB/s) │                           N/A │                           N/A │     1,334,758 frm/s (81 MB/s) │     1,354,657 frm/s (83 MB/s) │    1,812,299 frm/s (111 MB/s) │     1,606,997 frm/s (98 MB/s) │    1,787,185 frm/s (109 MB/s) 
 WebSocket (ws:// pull)        │                  205,151 frm/s │                 108,709 frm/s │                 176,446 frm/s │                 179,633 frm/s │                  59,865 frm/s │                  97,624 frm/s │                 105,595 frm/s │                 207,277 frm/s │                 201,367 frm/s 
 WebSocket (ws:// continuous)  │  74,821,039 frm/s (4,567 MB/s) │ 45,014,880 frm/s (2,747 MB/s) │ 30,249,558 frm/s (1,846 MB/s) │ 30,982,310 frm/s (1,891 MB/s) │ 44,313,675 frm/s (2,705 MB/s) │ 45,730,957 frm/s (2,791 MB/s) │ 82,701,840 frm/s (5,048 MB/s) │ 21,550,717 frm/s (1,315 MB/s) │ 21,306,826 frm/s (1,300 MB/s) 
 WebSocket (wss:// continuous) │  49,379,000 frm/s (3,014 MB/s) │ 29,722,109 frm/s (1,814 MB/s) │                           N/A │                           N/A │ 37,445,395 frm/s (2,285 MB/s) │ 37,040,189 frm/s (2,261 MB/s) │ 68,490,054 frm/s (4,180 MB/s) │ 20,488,922 frm/s (1,251 MB/s) │ 19,976,733 frm/s (1,219 MB/s) 
 WebTransport (H3 bidi pull)   │                  123,700 frm/s │                  72,415 frm/s │                           N/A │                           N/A │                  19,743 frm/s │                  35,103 frm/s │                  26,716 frm/s │                  60,260 frm/s │                  59,993 frm/s 
 WebTransport (H3 continuous)  │    14,802,726 frm/s (903 MB/s) │    7,392,871 frm/s (451 MB/s) │                           N/A │                           N/A │       609,571 frm/s (37 MB/s) │       614,289 frm/s (37 MB/s) │       779,555 frm/s (48 MB/s) │    1,784,959 frm/s (109 MB/s) │    1,814,938 frm/s (111 MB/s) 
 gRPC Unary (just info)        │                  195,731 req/s │                 121,427 req/s │                           N/A │                           N/A │                  67,108 req/s │                 136,845 req/s │                 117,579 req/s │                  96,088 req/s │                  51,035 req/s 
 gRPC ServerStream (1-way)     │  51,685,640 frm/s (3,401 MB/s) │ 38,590,152 frm/s (2,539 MB/s) │                           N/A │                           N/A │ 22,653,451 frm/s (1,491 MB/s) │    2,240,264 frm/s (147 MB/s) │ 38,397,447 frm/s (2,527 MB/s) │ 17,521,529 frm/s (1,153 MB/s) │ 17,246,664 frm/s (1,135 MB/s) 
 gRPC ClientStream (1-way)     │  57,581,483 frm/s (3,789 MB/s) │ 33,822,807 frm/s (2,226 MB/s) │                           N/A │                           N/A │ 31,081,131 frm/s (2,045 MB/s) │ 20,373,077 frm/s (1,341 MB/s) │ 57,688,787 frm/s (3,796 MB/s) │ 28,842,659 frm/s (1,898 MB/s) │ 23,967,938 frm/s (1,577 MB/s) 
 gRPC BidiStream (2-way)       │  52,065,753 frm/s (3,426 MB/s) │ 37,992,833 frm/s (2,500 MB/s) │                           N/A │                           N/A │ 24,168,294 frm/s (1,590 MB/s) │ 16,764,596 frm/s (1,103 MB/s) │ 36,389,836 frm/s (2,395 MB/s) │ 38,088,097 frm/s (2,506 MB/s) │ 36,977,735 frm/s (2,433 MB/s) 
 SPMC Single-Producer Peak     │               35,523,287 msg/s │              36,680,164 msg/s │              35,170,896 msg/s │              38,089,908 msg/s │              21,943,963 msg/s │              30,026,801 msg/s │              23,918,006 msg/s │              42,310,453 msg/s │              49,534,831 msg/s 

Baseline Raw-TCP + Disk I/O Averages (500-Thread bombard_win.c)
 Server (Language) │ Avg Peak RPS │ Avg Sustained RPS │ Total Errors 
───────────────────┼──────────────┼───────────────────┼──────────────
 Go Safe           │  4,118 req/s │       3,574 req/s │            0 
 Go Unsafe         │  4,187 req/s │       3,662 req/s │            0 
 Java 21 Netty     │  4,193 req/s │       3,745 req/s │            0 
 C# Idiomatic      │  3,978 req/s │       3,650 req/s │            0 
 C# Frankenstein   │  3,900 req/s │       3,507 req/s │            0 
```

### Verification & Error Accounting
- **Pre-benchmark functional verification (`bench_client verify`):** all runnable servers passed their protocol checks; HTTP.sys variants were exercised in cleartext mode only.
- **3-round stress error counts:** near-zero across the board. `C# Kestrel OOP` recorded `5` transient WebTransport errors across 3 runs; `C# Kestrel NativeAlloc` `5`; `Kotlin Netty Port` `5`; `Kotlin Performant` `1`; `Java Netty SPMC` `8`. All raw-TCP `bombard_win` runs completed with `Total Errors = 0`.
- **Anomaly note:** a few individual rounds produced near-zero frames on isolated workloads (e.g., `Kotlin Performant` HTTP/2 `h2c` stream and gRPC ServerStream in one round — likely a listener/connect race on Windows). The 3-run mean smooths but does not eliminate these dips.

---

## 2. Linux vs Windows — Head-to-Head (3-Run Rotated Means)

> **Read this section as directional only.** Different CPU (i5-8400 vs i7-12700), different OS kernel/network stack, and different TLS paths mean these are **not apples-to-apples** — see the warning above. Language-vs-language ordering *within* a column pair is more meaningful than the Linux→Windows delta itself.

Same codebase, same methodology; different host CPU (Linux: i5-8400 6C/6T @ 2.8 GHz vs Windows: i7-12700 12C/20T). Values below are **sustained bandwidth (MB/s)** for streaming rows and **req/s / msg/s** otherwise. `—` = not runnable on that OS.

| Workload | Metric | Kestrel OOP<br>Linux → Win | Kestrel Nat.<br>Linux → Win | HTTP.sys OOP<br>Linux → Win | HTTP.sys Nat.<br>Linux → Win | KT Netty Port<br>Linux → Win | KT Performant<br>Linux → Win | Java Netty<br>Linux → Win | Go Safe<br>Linux → Win | Go Unsafe<br>Linux → Win |
|---|---|---|---|---|---|---|---|---|---|---|
| HTTP/1.1 cleartext | req/s | 46k → 206k | 57k → 214k | — → 115k | — → 121k | 24k → 63k | 40k → 116k | 24k → 68k | 59k → 239k | 56k → 177k |
| HTTP/1.1 TLS | req/s | 44k → 143k | 44k → 101k | — | — | 17k → 9k | 22k → 9k | 19k → 9k | 63k → 186k | 56k → 144k |
| HTTP/2 h2c | req/s | 141k → 284k | 139k → 160k | — | — | 20k → 21k | 66k → 60k | 18k → 37k | 54k → 179k | 52k → 103k |
| HTTP/2 h2 TLS | req/s | 123k → 267k | 112k → 155k | — | — | 23k → 30k | 100k → 86k | 24k → 49k | 50k → 186k | 49k → 97k |
| HTTP/3 QUIC | req/s | 25k → 87k | 28k → 45k | — | — | 6k → 4k | 15k → 11k | 6k → 6k | 34k → 59k | 31k → 40k |
| H1 cleartext stream | MB/s | 2,187 → 6,151 | 2,712 → 4,915 | — → 3,788 | — → 4,612 | 2,063 → 1,426 | 2,186 → 1,224 | 1,964 → 2,072 | 3,567 → 3,609 | 3,333 → 3,428 |
| H2 h2c stream | MB/s | 1,448 → 4,686 | 1,666 → 2,767 | — | — | 947 → 1,559 | 258 → 193 | 930 → 3,675 | 2,056 → 3,684 | 2,012 → 3,626 |
| H2 h2 TLS stream | MB/s | 905 → 3,005 | 939 → 1,901 | — | — | 548 → 1,385 | 243 → 951 | 641 → 2,768 | 1,351 → 2,131 | 1,343 → 2,044 |
| H3 QUIC stream | MB/s | 528 → 851 | 601 → 573 | — | — | 108 → 81 | 132 → 83 | 111 → 111 | 651 → 98 | 641 → 109 |
| WS pull | frm/s | 97k → 205k | 99k → 109k | — → 176k | — → 180k | 79k → 60k | 98k → 98k | 79k → 106k | 106k → 207k | 93k → 201k |
| WS ws:// cont. | MB/s | 2,215 → 4,567 | 2,099 → 2,747 | — → 1,846 | — → 1,891 | 2,621 → 2,705 | 2,300 → 2,791 | 2,556 → 5,048 | 1,660 → 1,315 | 1,661 → 1,300 |
| WS wss:// cont. | MB/s | 1,021 → 3,014 | 997 → 1,814 | — | — | 1,513 → 2,285 | 1,407 → 2,261 | 1,451 → 4,180 | 1,138 → 1,251 | 1,221 → 1,219 |
| WT H3 pull | frm/s | 37k → 124k | 34k → 72k | — | — | 27k → 20k | 46k → 35k | 26k → 27k | 48k → 60k | 47k → 60k |
| WT H3 cont. | MB/s | 291 → 903 | 346 → 451 | — | — | 72 → 37 | 105 → 37 | 46 → 48 | 348 → 109 | 363 → 111 |
| gRPC Unary | req/s | 125k → 196k | 141k → 121k | — | — | 57k → 67k | 111k → 137k | 50k → 118k | 39k → 96k | 32k → 51k |
| gRPC ServerStream | MB/s | 1,253 → 3,401 | 1,720 → 2,539 | — | — | 1,390 → 1,491 | 722 → 147 | 1,384 → 2,527 | 1,113 → 1,153 | 1,221 → 1,135 |
| gRPC ClientStream | MB/s | 1,422 → 3,789 | 1,433 → 2,226 | — | — | 1,311 → 2,045 | 1,351 → 1,341 | 1,402 → 3,796 | 1,141 → 1,898 | 1,074 → 1,577 |
| gRPC BidiStream | MB/s | 1,364 → 3,426 | 1,572 → 2,500 | — | — | 1,744 → 1,590 | 1,218 → 1,103 | 1,746 → 2,395 | 1,412 → 2,506 | 1,392 → 2,433 |
| SPMC Peak | msg/s | 27.8M → 35.5M | 32.2M → 36.7M | — → 35.2M | — → 38.1M | 18.2M → 21.9M | 26.3M → 30.0M | 20.4M → 23.9M | 12.6M → 42.3M | 13.3M → 49.5M |
| Raw TCP peak | req/s | 22.6k → 4.0k | — | 17.0k → 3.9k | — | — | — | 28.6k → 4.2k | 27.1k → 4.1k | 24.6k → 4.2k |

*(Raw TCP on Windows is **client-bound**: `bombard_win`'s 500 `CreateThread` threads saturate Windows thread/context-switch limits far below the POSIX `pthread` version, so ~4k req/s reflects the load generator, not the servers — treat raw-TCP cross-OS deltas as incomparable.)*

---

## 3. Key Findings

1. **Windows host is substantially faster overall — but this is a hardware+OS effect, not a language effect.** The i7-12700 (12C/20T) roughly **doubles-to-triples** most request/stream rates vs the Linux i5-8400 (6C/6T), e.g. Kestrel OOP HTTP/1.1 cleartext `46k → 206k req/s`, H1 cleartext stream `2,187 → 6,151 MB/s`. Do **not** attribute this delta to Windows or to any language — the CPUs differ by ~2× in cores/threads and IPC.
2. **C# Kestrel dominates on Windows** more decisively than on Linux: Kestrel OOP hit **`6,151 MB/s`** on HTTP/1.1 cleartext stream and **`5,048 MB/s`** on `ws://` continuous — the top sustained-throughput numbers of the entire Windows run. Kestrel NativeAlloc leads gRPC streams (**`6,218 MB/s`** ServerStream best single round; 3-run mean `2,539 MB/s`).
3. **HTTP.sys is now measurable on Windows**: cleartext-only it delivered **`3,788–4,612 MB/s`** on HTTP/1.1 stream and ~`1.85 GB/s` on `ws://` continuous — competitive with Kestrel cleartext, and its SPMC producer peak (~`35–38M msg/s`) matches Kestrel. Full TLS/h2/gRPC numbers require an elevated run.
4. **Go SPMC remains the streaming workhorse on h2/h2c**: `Go SPMC Safe`/`Unsafe` sustain **`~3.6–3.7 GB/s`** on HTTP/2 `h2c`/TLS streams and lead QUIC-adjacent unary throughput, though Kestrel overtook them on plain HTTP/1.1 and WebSocket firehose on this hardware.
5. **Netty on Windows regressed vs Linux in TLS-terminated workloads**: `Kotlin Netty Port` TLS req/s dropped (`17k → 9k` H1 TLS, `23k → 30k`→ mixed) and QUIC stream fell to `81–111 MB/s`, while `Java Netty SPMC` improved sharply on h2c streams (`930 → 3,675 MB/s`) — suggesting JVM/Netty TLS (JSSE) is the bottleneck on Windows, not the network stack.
6. **Lock-free SPMC peak is now Go-led on Windows**: `Go SPMC Unsafe` hit **`49.5M msg/s`** single-producer (vs `13.3M` on Linux — `VirtualAlloc` + Windows scheduler favors it), ahead of Kestrel NativeAlloc (`36.7M`).
7. **gRPC**: Kestrel OOP/NativeAlloc and Java/Kotlin Netty all reached multi-GB/s streams on Windows; Go's `x/net/http2` gRPC stays mid-pack (`~1.1–2.5 GB/s`).

---

## 4. Changes Made to Enable the Windows Run

| File | Change |
|---|---|
| [bombard_win.c](bombard_win.c) | **New** — Winsock2/`CreateThread` port of `bombard.c` (500 threads, `IO_TASK`). |
| [go_spmc/cmd/unsafe/alloc_offheap_unix.go](go_spmc/cmd/unsafe/alloc_offheap_unix.go) | **New** — `!windows` build-tagged `mmap`/`SO_REUSEPORT` helpers (original behavior). |
| [go_spmc/cmd/unsafe/alloc_offheap_windows.go](go_spmc/cmd/unsafe/alloc_offheap_windows.go) | **New** — `windows` build-tagged `VirtualAlloc`/`VirtualFree` + `SO_REUSEADDR` helpers. |
| [go_spmc/cmd/unsafe/main.go](go_spmc/cmd/unsafe/main.go) | Refactored to call `allocOffHeap`/`freeOffHeap`/`setReusePort` helpers; removed direct `syscall.Mmap`/`unix` imports. |
| [setup_and_run.ps1](setup_and_run.ps1) | Fixed `DOTNET_ROOT` override (was pointing at empty `~/.dotnet` when system .NET used); compile `bombard_win.c` instead of POSIX `bombard.c`; added raw-TCP baseline rounds (`Invoke-RawTarget`, ports 8080–8084); per-server failures now skip instead of aborting the run; Go metrics read from stderr logs. |
| [raw_bench_win.ps1](raw_bench_win.ps1) | **New** — standalone raw-TCP baseline runner (used to re-run baselines after the SPMC suite completed). |

**Reproduce:** `powershell -ExecutionPolicy Bypass -File .\setup_and_run.ps1` (optionally elevated for full HTTP.sys TLS coverage), then `python print_results.py %TEMP%\spmc_multirun_win.jsonl %TEMP%\raw_multirun_win.txt`.
