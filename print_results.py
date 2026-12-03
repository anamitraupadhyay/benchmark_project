#!/usr/bin/env python3
"""Print averaged multi-protocol SPMC and raw-TCP benchmark tables across all languages."""
import json
import os
import statistics
import sys
from collections import defaultdict

jsonl_path = sys.argv[1] if len(sys.argv) > 1 else "/tmp/spmc_multirun.jsonl"
raw_path = sys.argv[2] if len(sys.argv) > 2 else "/tmp/raw_multirun.txt"

SPMC_SERVERS = [
    "C# Kestrel OOP",
    "C# Kestrel NativeAlloc",
    "C# HTTP.sys OOP",
    "C# HTTP.sys NativeAlloc",
    "Kotlin Netty Port",
    "Kotlin Performant",
    "Java Netty SPMC",
    "Go SPMC Safe",
    "Go SPMC Unsafe",
]

WORKLOAD_ORDER = [
    ("HTTP/1.1 (cleartext)", "req/s", False),
    ("HTTP/1.1 (TLS)", "req/s", False),
    ("HTTP/2 (h2c)", "req/s", False),
    ("HTTP/2 (TLS h2)", "req/s", False),
    ("HTTP/3 (QUIC)", "req/s", False),
    ("HTTP/1.1 (cleartext stream)", "frm/s", True),
    ("HTTP/2 (h2c stream)", "frm/s", True),
    ("HTTP/2 (TLS h2 stream)", "frm/s", True),
    ("HTTP/3 (QUIC stream)", "frm/s", True),
    ("WebSocket (ws:// pull)", "frm/s", False),
    ("WebSocket (ws:// continuous)", "frm/s", True),
    ("WebSocket (wss:// continuous)", "frm/s", True),
    ("WebTransport (H3 bidi pull)", "frm/s", False),
    ("WebTransport (H3 continuous)", "frm/s", True),
    ("gRPC Unary (just info)", "req/s", False),
    ("gRPC ServerStream (1-way)", "frm/s", True),
    ("gRPC ClientStream (1-way)", "frm/s", True),
    ("gRPC BidiStream (2-way)", "frm/s", True),
    ("SPMC Single-Producer Peak", "msg/s", False),
]

def print_box_table(title, headers, rows):
    widths = [len(h) for h in headers]
    for r in rows:
        for i, cell in enumerate(r):
            widths[i] = max(widths[i], len(cell))

    def fmt_row(cells):
        parts = [f" {cells[0]:<{widths[0]}} "]
        for i in range(1, len(cells)):
            parts.append(f" {cells[i]:>{widths[i]}} ")
        return "│".join(parts)

    sep = "┼".join("─" * (w + 2) for w in widths)
    print(f"\n{title}")
    print(fmt_row(headers))
    print(sep)
    for r in rows:
        print(fmt_row(r))

if os.path.exists(jsonl_path):
    rates = defaultdict(list)
    mbps = defaultdict(list)
    errors_sum = defaultdict(int)
    rounds = 0
    with open(jsonl_path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            rec = json.loads(line)
            key = (rec["workload"], rec["server"])
            rates[key].append(float(rec["rate"]))
            mbps[key].append(float(rec.get("mbps", 0.0)))
            errors_sum[key] += int(rec.get("errors", 0))
            rounds = max(rounds, len(rates[key]))

    has_any_for_server = {s: any((w, s) in rates for w, _, _ in WORKLOAD_ORDER) for s in SPMC_SERVERS}

    table_rows = []
    for workload, unit, show_bw in WORKLOAD_ORDER:
        if not any((workload, s) in rates for s in SPMC_SERVERS):
            continue
        row = [workload]
        for s in SPMC_SERVERS:
            vals = rates.get((workload, s), [])
            if vals:
                avg_r = statistics.mean(vals)
                if show_bw:
                    avg_bw = statistics.mean(mbps[(workload, s)])
                    row.append(f"{avg_r:,.0f} {unit} ({avg_bw:,.0f} MB/s)")
                else:
                    row.append(f"{avg_r:,.0f} {unit}")
            elif not has_any_for_server[s] and "HTTP.sys" in s:
                row.append("Win-only")
            else:
                row.append("N/A")
        table_rows.append(row)

    print_box_table(
        f"Multi-Protocol SPMC Averages ({rounds}-Run Rotated Mean; Sustained Bandwidth in MB/s for Video/Stream Rows)",
        ["Protocol Workload"] + SPMC_SERVERS,
        table_rows,
    )

if os.path.exists(raw_path):
    raw_data = defaultdict(list)
    with open(raw_path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or "|" not in line:
                continue
            name, stats, errs = line.split("|")
            pk, avg = map(float, stats.split())
            raw_data[name].append((pk, avg, int(errs)))

    raw_rows = []
    for name in ["Go Safe", "Go Unsafe", "Java 21 Netty", "C# Idiomatic", "C# Frankenstein"]:
        vals = raw_data.get(name, [])
        if vals:
            pk_avg = statistics.mean(v[0] for v in vals)
            sust_avg = statistics.mean(v[1] for v in vals)
            tot_err = sum(v[2] for v in vals)
            raw_rows.append([name, f"{pk_avg:,.0f} req/s", f"{sust_avg:,.0f} req/s", str(tot_err)])

    if raw_rows:
        print_box_table(
            "Baseline Raw-TCP + Disk I/O Averages (500-Thread bombard.c)",
            ["Server (Language)", "Avg Peak RPS", "Avg Sustained RPS", "Total Errors"],
            raw_rows,
        )
