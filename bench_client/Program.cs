using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Http;
using System.Net.Quic;
using System.Net.Security;
using System.Net.WebSockets;
using System.Text;

if (args.Length < 5)
{
    Console.WriteLine("Usage: bench_client <verify|stress> <name> <http1Port> <h2cPort> <tlsQuicPort> [durationSec=4] [concurrency=64] [jsonlOutPath]");
    return 1;
}

string mode = args[0];
string name = args[1];
int http1Port = int.Parse(args[2]);
int h2cPort = int.Parse(args[3]);
int tlsQuicPort = int.Parse(args[4]);
int durationSec = args.Length > 5 ? int.Parse(args[5]) : 4;
int concurrency = args.Length > 6 ? int.Parse(args[6]) : 64;
string? jsonlOut = args.Length > 7 ? args[7] : null;

if (mode == "verify")
{
    return await RunVerifyAsync(name, http1Port, h2cPort, tlsQuicPort) ? 0 : 1;
}

await RunStressSuiteAsync(name, http1Port, h2cPort, tlsQuicPort, durationSec, concurrency, jsonlOut);
return 0;

static HttpClient CreateHttpClient(HttpVersion version)
{
    var handler = new SocketsHttpHandler
    {
        UseProxy = false,
        MaxConnectionsPerServer = 512,
        EnableMultipleHttp2Connections = true,
        EnableMultipleHttp3Connections = true,
        PooledConnectionLifetime = TimeSpan.FromMinutes(5),
        SslOptions = new SslClientAuthenticationOptions
        {
            RemoteCertificateValidationCallback = (_, _, _, _) => true
        }
    };
    return new HttpClient(handler)
    {
        DefaultRequestVersion = version switch
        {
            HttpVersion.H11 => System.Net.HttpVersion.Version11,
            HttpVersion.H20 => System.Net.HttpVersion.Version20,
            _ => System.Net.HttpVersion.Version30
        },
        DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        Timeout = Timeout.InfiniteTimeSpan
    };
}

static HttpClient[] CreateClientPool(HttpVersion version, int poolSize)
{
    var arr = new HttpClient[poolSize];
    for (int i = 0; i < poolSize; i++) arr[i] = CreateHttpClient(version);
    return arr;
}

static void DisposeClientPool(HttpClient[] pool)
{
    foreach (var c in pool) c.Dispose();
}

static async Task<bool> RunVerifyAsync(string name, int http1Port, int h2cPort, int tlsQuicPort)
{
    Console.WriteLine($"=== Verifying All Protocols on {name} ===");
    bool allOk = true;

    async Task Check(string label, Func<Task<string>> fn)
    {
        try
        {
            string info = await fn();
            Console.WriteLine($"  [PASS] {label}: {info}");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"  [FAIL] {label}: {ex.GetType().Name}: {ex.Message}");
            allOk = false;
        }
    }

    await Check("HTTP/1.1 cleartext", async () =>
    {
        using var c = CreateHttpClient(HttpVersion.H11);
        using var resp = await c.GetAsync($"http://127.0.0.1:{http1Port}/spmc");
        resp.EnsureSuccessStatusCode();
        var bytes = await resp.Content.ReadAsByteArrayAsync();
        return $"status={(int)resp.StatusCode} ver={resp.Version} bytes={bytes.Length} seq={BitConverter.ToInt64(bytes, 0)}";
    });

    await Check("HTTP/1.1 continuous stream", async () =>
    {
        using var c = CreateHttpClient(HttpVersion.H11);
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(300));
        using var resp = await c.GetAsync($"http://127.0.0.1:{http1Port}/spmc/stream?mode=continuous", HttpCompletionOption.ResponseHeadersRead, cts.Token);
        resp.EnsureSuccessStatusCode();
        using var s = await resp.Content.ReadAsStreamAsync(cts.Token);
        byte[] buf = new byte[4096];
        int n = await s.ReadAsync(buf, cts.Token);
        return $"status={(int)resp.StatusCode} ver={resp.Version} chunkBytes={n}";
    });

    async Task<bool> ProbeVerifyHttpAsync(string url, HttpVersion ver)
    {
        try
        {
            using var c = CreateHttpClient(ver);
            using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(1500));
            using var resp = await c.GetAsync(url, HttpCompletionOption.ResponseHeadersRead, cts.Token);
            return resp.IsSuccessStatusCode;
        }
        catch { return false; }
    }

    async Task<bool> ProbeVerifyWtAsync()
    {
        if (tlsQuicPort <= 0) return false;
        try
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(1500));
            await using var wt = await WebTransportClient.ConnectAsync("127.0.0.1", tlsQuicPort, "/wt", cts.Token);
            return true;
        }
        catch { return false; }
    }

    bool verifyH2c = h2cPort > 0;
    bool verifyTls = tlsQuicPort > 0 && (verifyH2c || await ProbeVerifyHttpAsync($"https://127.0.0.1:{tlsQuicPort}/spmc", HttpVersion.H11));
    bool verifyH2Tls = verifyTls && (verifyH2c || await ProbeVerifyHttpAsync($"https://127.0.0.1:{tlsQuicPort}/spmc", HttpVersion.H20));
    bool verifyH3 = verifyTls && (verifyH2c || await ProbeVerifyHttpAsync($"https://127.0.0.1:{tlsQuicPort}/spmc", HttpVersion.H30));
    bool verifyWt = verifyH3 && (verifyH2c || await ProbeVerifyWtAsync());

    await Check("HTTP/1.1 TLS", async () =>
    {
        if (!verifyTls) return "SKIP (TLS disabled/unavailable)";
        using var c = CreateHttpClient(HttpVersion.H11);
        using var resp = await c.GetAsync($"https://127.0.0.1:{tlsQuicPort}/spmc");
        resp.EnsureSuccessStatusCode();
        var bytes = await resp.Content.ReadAsByteArrayAsync();
        return $"status={(int)resp.StatusCode} ver={resp.Version} bytes={bytes.Length} seq={BitConverter.ToInt64(bytes, 0)}";
    });

    await Check("HTTP/2 cleartext (h2c)", async () =>
    {
        if (!verifyH2c) return "SKIP (h2c unsupported on target)";
        using var c = CreateHttpClient(HttpVersion.H20);
        using var resp = await c.GetAsync($"http://127.0.0.1:{h2cPort}/spmc");
        resp.EnsureSuccessStatusCode();
        var bytes = await resp.Content.ReadAsByteArrayAsync();
        return $"status={(int)resp.StatusCode} ver={resp.Version} bytes={bytes.Length} seq={BitConverter.ToInt64(bytes, 0)}";
    });

    await Check("HTTP/2 TLS (h2)", async () =>
    {
        if (!verifyH2Tls) return "SKIP (HTTP/2 TLS unavailable)";
        using var c = CreateHttpClient(HttpVersion.H20);
        using var resp = await c.GetAsync($"https://127.0.0.1:{tlsQuicPort}/spmc");
        resp.EnsureSuccessStatusCode();
        var bytes = await resp.Content.ReadAsByteArrayAsync();
        return $"status={(int)resp.StatusCode} ver={resp.Version} bytes={bytes.Length} seq={BitConverter.ToInt64(bytes, 0)}";
    });

    await Check("HTTP/3 (QUIC)", async () =>
    {
        if (!verifyH3) return "SKIP (HTTP/3 QUIC unavailable)";
        using var c = CreateHttpClient(HttpVersion.H30);
        using var resp = await c.GetAsync($"https://127.0.0.1:{tlsQuicPort}/spmc");
        resp.EnsureSuccessStatusCode();
        var bytes = await resp.Content.ReadAsByteArrayAsync();
        return $"status={(int)resp.StatusCode} ver={resp.Version} bytes={bytes.Length} seq={BitConverter.ToInt64(bytes, 0)}";
    });

    await Check("WebSocket (ws://)", async () =>
    {
        using var ws = new ClientWebSocket();
        await ws.ConnectAsync(new Uri($"ws://127.0.0.1:{http1Port}/ws"), CancellationToken.None);
        await ws.SendAsync("PING"u8.ToArray(), WebSocketMessageType.Binary, true, CancellationToken.None);
        var buf = new byte[256];
        var res = await ws.ReceiveAsync(buf, CancellationToken.None);
        await ws.CloseAsync(WebSocketCloseStatus.NormalClosure, "ok", CancellationToken.None);
        return $"bytes={res.Count} seq={BitConverter.ToInt64(buf, 0)}";
    });

    await Check("WebSocket TLS (wss://)", async () =>
    {
        if (!verifyTls) return "SKIP (TLS unavailable)";
        using var ws = new ClientWebSocket();
        ws.Options.RemoteCertificateValidationCallback = (_, _, _, _) => true;
        await ws.ConnectAsync(new Uri($"wss://127.0.0.1:{tlsQuicPort}/ws"), CancellationToken.None);
        await ws.SendAsync("PING"u8.ToArray(), WebSocketMessageType.Binary, true, CancellationToken.None);
        var buf = new byte[256];
        var res = await ws.ReceiveAsync(buf, CancellationToken.None);
        await ws.CloseAsync(WebSocketCloseStatus.NormalClosure, "ok", CancellationToken.None);
        return $"bytes={res.Count} seq={BitConverter.ToInt64(buf, 0)}";
    });

    await Check("WebTransport (HTTP/3 Extended CONNECT)", async () =>
    {
        if (!verifyWt) return "SKIP (WebTransport unavailable)";
        await using var wt = await WebTransportClient.ConnectAsync("127.0.0.1", tlsQuicPort, "/wt", CancellationToken.None);
        await using var stream = await wt.OpenBidiStreamAsync(CancellationToken.None);
        await stream.WriteAsync("PING"u8.ToArray());
        var buf = new byte[64];
        int n = await ReadExactAtLeastAsync(stream, buf, 64, CancellationToken.None);
        return $"sessionId={wt.SessionId} streamBytes={n} seq={BitConverter.ToInt64(buf, 0)}";
    });

    string? grpcBase = verifyH2c ? $"http://127.0.0.1:{h2cPort}" : (verifyH2Tls ? $"https://127.0.0.1:{tlsQuicPort}" : null);

    await Check("gRPC Unary (just info)", async () =>
    {
        if (grpcBase is null) return "SKIP (HTTP/2 gRPC unavailable)";
        using var c = CreateHttpClient(HttpVersion.H20);
        byte[] reqPayload = BuildGrpcSingleFrame("INFO"u8);
        using var req = new HttpRequestMessage(HttpMethod.Post, $"{grpcBase}/spmc.SpmcService/Unary")
        {
            Version = System.Net.HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = new ByteArrayContent(reqPayload)
        };
        req.Content.Headers.TryAddWithoutValidation("content-type", "application/grpc");
        using var resp = await c.SendAsync(req);
        resp.EnsureSuccessStatusCode();
        byte[] body = await resp.Content.ReadAsByteArrayAsync();
        string status = resp.TrailingHeaders.TryGetValues("grpc-status", out var vals) ? string.Join(",", vals) : "?";
        if (status != "0") throw new IOException($"Expected grpc-status=0, got {status}");
        if (body.Length != 69 || body[0] != 0 || System.Buffers.Binary.BinaryPrimitives.ReadInt32BigEndian(body.AsSpan(1, 4)) != 64)
            throw new IOException($"Invalid 69B gRPC frame: len={body.Length}");
        return $"grpc-status={status} bytes={body.Length} seq={BitConverter.ToInt64(body, 5)}";
    });

    await Check("gRPC ServerStream (1-way)", async () =>
    {
        if (grpcBase is null) return "SKIP (HTTP/2 gRPC unavailable)";
        using var c = CreateHttpClient(HttpVersion.H20);
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(500));
        using var req = new HttpRequestMessage(HttpMethod.Post, $"{grpcBase}/spmc.SpmcService/ServerStream")
        {
            Version = System.Net.HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = new ByteArrayContent(BuildGrpcSingleFrame("SUB"u8))
        };
        req.Content.Headers.TryAddWithoutValidation("content-type", "application/grpc");
        using var resp = await c.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, cts.Token);
        resp.EnsureSuccessStatusCode();
        using var s = await resp.Content.ReadAsStreamAsync(cts.Token);
        byte[] buf = new byte[4096];
        int n = await ReadExactAtLeastAsync(s, buf, 69, cts.Token);
        if (n < 69 || buf[0] != 0) throw new IOException($"Invalid ServerStream frame: bytes={n}");
        int payloadLen = System.Buffers.Binary.BinaryPrimitives.ReadInt32BigEndian(buf.AsSpan(1, 4));
        if (payloadLen != 64) throw new IOException($"Expected payloadLen=64, got {payloadLen}");
        return $"bytes={n} firstPayloadLen={payloadLen}";
    });

    await Check("gRPC ClientStream (1-way)", async () =>
    {
        if (grpcBase is null) return "SKIP (HTTP/2 gRPC unavailable)";
        using var c = CreateHttpClient(HttpVersion.H20);
        var content = new GrpcPushContent(async (stream, ct) =>
        {
            byte[] f = BuildGrpcSingleFrame(new byte[64]);
            await stream.WriteAsync(f, ct);
            await stream.WriteAsync(f, ct);
            await stream.FlushAsync(ct);
        });
        using var req = new HttpRequestMessage(HttpMethod.Post, $"{grpcBase}/spmc.SpmcService/ClientStream")
        {
            Version = System.Net.HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = content
        };
        using var resp = await c.SendAsync(req);
        resp.EnsureSuccessStatusCode();
        byte[] body = await resp.Content.ReadAsByteArrayAsync();
        string status = resp.TrailingHeaders.TryGetValues("grpc-status", out var vals) ? string.Join(",", vals) : "?";
        if (status != "0") throw new IOException($"Expected grpc-status=0, got {status}");
        if (body.Length != 69 || body[0] != 0 || System.Buffers.Binary.BinaryPrimitives.ReadInt32BigEndian(body.AsSpan(1, 4)) != 64)
            throw new IOException($"Invalid 69B ClientStream frame: len={body.Length}");
        return $"grpc-status={status} bytes={body.Length} seq={BitConverter.ToInt64(body, 5)}";
    });

    await Check("gRPC BidiStream (2-way)", async () =>
    {
        if (grpcBase is null) return "SKIP (HTTP/2 gRPC unavailable)";
        using var c = CreateHttpClient(HttpVersion.H20);
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(800));
        var gotFirstReply = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var content = new GrpcPushContent(async (stream, ct) =>
        {
            byte[] f = BuildGrpcSingleFrame(new byte[64]);
            await stream.WriteAsync(f, ct);
            await stream.FlushAsync(ct);
            await gotFirstReply.Task.WaitAsync(ct);
        });
        using var req = new HttpRequestMessage(HttpMethod.Post, $"{grpcBase}/spmc.SpmcService/BidiStream")
        {
            Version = System.Net.HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = content
        };
        using var resp = await c.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, cts.Token);
        resp.EnsureSuccessStatusCode();
        using var s = await resp.Content.ReadAsStreamAsync(cts.Token);
        byte[] buf = new byte[4096];
        int n = await ReadExactAtLeastAsync(s, buf, 69, cts.Token);
        gotFirstReply.TrySetResult();
        if (n < 69 || buf[0] != 0 || System.Buffers.Binary.BinaryPrimitives.ReadInt32BigEndian(buf.AsSpan(1, 4)) != 64)
            throw new IOException($"Invalid BidiStream frame: bytes={n}");
        return $"bidiBytes={n} seq={BitConverter.ToInt64(buf, 5)}";
    });

    return allOk;
}

static async Task RunStressSuiteAsync(
    string name,
    int http1Port,
    int h2cPort,
    int tlsQuicPort,
    int durationSec,
    int concurrency,
    string? jsonlOut)
{
    Console.WriteLine($"\n================================================================================");
    Console.WriteLine($"STRESS BENCHMARK: {name} | duration={durationSec}s | concurrency={concurrency}");
    Console.WriteLine($"================================================================================");

    void Emit(string workload, double rate, string unit, double mbps, long errs)
    {
        if (!string.IsNullOrEmpty(jsonlOut))
        {
            string line = $"{{\"server\":\"{name}\",\"workload\":\"{workload}\",\"rate\":{rate:F2},\"unit\":\"{unit}\",\"mbps\":{mbps:F2},\"errors\":{errs}}}\n";
            File.AppendAllText(jsonlOut, line);
        }
    }

    async Task<bool> ProbeHttpAsync(string url, HttpVersion ver)
    {
        try
        {
            using var c = CreateHttpClient(ver);
            using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(1500));
            using var resp = await c.GetAsync(url, HttpCompletionOption.ResponseHeadersRead, cts.Token);
            return resp.IsSuccessStatusCode;
        }
        catch { return false; }
    }

    async Task<bool> ProbeWtAsync()
    {
        if (tlsQuicPort <= 0) return false;
        try
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(1500));
            await using var wt = await WebTransportClient.ConnectAsync("127.0.0.1", tlsQuicPort, "/wt", cts.Token);
            return true;
        }
        catch { return false; }
    }

    bool hasH2c = h2cPort > 0;
    bool hasTls = tlsQuicPort > 0 && (hasH2c || await ProbeHttpAsync($"https://127.0.0.1:{tlsQuicPort}/spmc", HttpVersion.H11));
    bool hasH2Tls = hasTls && (hasH2c || await ProbeHttpAsync($"https://127.0.0.1:{tlsQuicPort}/spmc", HttpVersion.H20));
    bool hasH3 = hasTls && (hasH2c || await ProbeHttpAsync($"https://127.0.0.1:{tlsQuicPort}/spmc", HttpVersion.H30));
    bool hasWt = hasH3 && (hasH2c || await ProbeWtAsync());

    await BenchHttpUnaryAsync("HTTP/1.1 (cleartext)", $"http://127.0.0.1:{http1Port}/spmc", HttpVersion.H11, durationSec, concurrency, Emit);
    if (hasTls) await BenchHttpUnaryAsync("HTTP/1.1 (TLS)", $"https://127.0.0.1:{tlsQuicPort}/spmc", HttpVersion.H11, durationSec, concurrency, Emit);
    if (hasH2c) await BenchHttpUnaryAsync("HTTP/2 (h2c)", $"http://127.0.0.1:{h2cPort}/spmc", HttpVersion.H20, durationSec, concurrency, Emit);
    if (hasH2Tls) await BenchHttpUnaryAsync("HTTP/2 (TLS h2)", $"https://127.0.0.1:{tlsQuicPort}/spmc", HttpVersion.H20, durationSec, concurrency, Emit);
    if (hasH3) await BenchHttpUnaryAsync("HTTP/3 (QUIC)", $"https://127.0.0.1:{tlsQuicPort}/spmc", HttpVersion.H30, durationSec, concurrency, Emit);

    await BenchHttpContinuousStreamAsync("HTTP/1.1 (cleartext stream)", $"http://127.0.0.1:{http1Port}/spmc/stream?mode=continuous", HttpVersion.H11, durationSec, concurrency, Emit);
    if (hasH2c) await BenchHttpContinuousStreamAsync("HTTP/2 (h2c stream)", $"http://127.0.0.1:{h2cPort}/spmc/stream?mode=continuous", HttpVersion.H20, durationSec, concurrency, Emit);
    if (hasH2Tls) await BenchHttpContinuousStreamAsync("HTTP/2 (TLS h2 stream)", $"https://127.0.0.1:{tlsQuicPort}/spmc/stream?mode=continuous", HttpVersion.H20, durationSec, concurrency, Emit);
    if (hasH3) await BenchHttpContinuousStreamAsync("HTTP/3 (QUIC stream)", $"https://127.0.0.1:{tlsQuicPort}/spmc/stream?mode=continuous", HttpVersion.H30, durationSec, concurrency, Emit);

    await BenchWebSocketAsync("WebSocket (ws:// pull)", $"ws://127.0.0.1:{http1Port}/ws", false, durationSec, concurrency, Emit);
    await BenchWebSocketAsync("WebSocket (ws:// continuous)", $"ws://127.0.0.1:{http1Port}/ws?mode=stream", true, durationSec, concurrency, Emit);
    if (hasTls) await BenchWebSocketAsync("WebSocket (wss:// continuous)", $"wss://127.0.0.1:{tlsQuicPort}/ws?mode=stream", true, durationSec, concurrency, Emit);

    if (hasWt) await BenchWebTransportAsync("WebTransport (H3 bidi pull)", tlsQuicPort, false, durationSec, concurrency, Emit);
    if (hasWt) await BenchWebTransportAsync("WebTransport (H3 continuous)", tlsQuicPort, true, durationSec, concurrency, Emit);

    string? grpcBase = hasH2c ? $"http://127.0.0.1:{h2cPort}" : (hasH2Tls ? $"https://127.0.0.1:{tlsQuicPort}" : null);
    if (grpcBase is not null)
    {
        await BenchGrpcUnaryAsync("gRPC Unary (just info)", $"{grpcBase}/spmc.SpmcService/Unary", durationSec, concurrency, Emit);
        await BenchGrpcServerStreamAsync("gRPC ServerStream (1-way)", $"{grpcBase}/spmc.SpmcService/ServerStream", durationSec, concurrency, Emit);
        await BenchGrpcClientStreamAsync("gRPC ClientStream (1-way)", $"{grpcBase}/spmc.SpmcService/ClientStream", durationSec, concurrency, Emit);
        await BenchGrpcBidiStreamAsync("gRPC BidiStream (2-way)", $"{grpcBase}/spmc.SpmcService/BidiStream", durationSec, concurrency, Emit);
    }
}

static async Task BenchHttpUnaryAsync(
    string label,
    string url,
    HttpVersion ver,
    int durationSec,
    int concurrency,
    Action<string, double, string, double, long> emit)
{
    int poolSize = ver == HttpVersion.H11 ? 1 : Math.Min(concurrency, 8);
    var clients = CreateClientPool(ver, poolSize);
    long reqs = 0, bytes = 0, errors = 0;

    try
    {
        // Warmup all pooled clients outside measured window
        foreach (var c in clients)
        {
            try
            {
                using var w = await c.GetAsync(url, HttpCompletionOption.ResponseHeadersRead);
                w.EnsureSuccessStatusCode();
                await w.Content.ReadAsByteArrayAsync();
            }
            catch { }
        }

        using var cts = new CancellationTokenSource();
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sw = new Stopwatch();

        var tasks = Enumerable.Range(0, concurrency).Select(idx => Task.Run(async () =>
        {
            var client = clients[idx % clients.Length];
            var httpVer = client.DefaultRequestVersion;
            byte[] drain = new byte[4096];
            await ready.Task;

            while (!cts.IsCancellationRequested)
            {
                try
                {
                    using var req = new HttpRequestMessage(HttpMethod.Get, url)
                    {
                        Version = httpVer,
                        VersionPolicy = HttpVersionPolicy.RequestVersionExact
                    };
                    using var resp = await client.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, cts.Token);
                    if (!resp.IsSuccessStatusCode)
                    {
                        Interlocked.Increment(ref errors);
                        continue;
                    }
                    using var s = await resp.Content.ReadAsStreamAsync(cts.Token);
                    int total = 0;
                    while (true)
                    {
                        int r = await s.ReadAsync(drain, cts.Token);
                        if (r == 0) break;
                        total += r;
                    }
                    Interlocked.Increment(ref reqs);
                    Interlocked.Add(ref bytes, total);
                }
                catch (OperationCanceledException) { break; }
                catch { Interlocked.Increment(ref errors); }
            }
        })).ToArray();

        sw.Start();
        cts.CancelAfter(TimeSpan.FromSeconds(durationSec));
        ready.SetResult();
        await Task.WhenAll(tasks);
        sw.Stop();

        double sec = sw.Elapsed.TotalSeconds;
        double rps = reqs / sec;
        double mbps = (bytes / (1024.0 * 1024.0)) / sec;
        Console.WriteLine($"  {label,-32} | {rps,11:N0} req/s | {mbps,8:F2} MB/s | err={errors}");
        emit(label, rps, "req/s", mbps, errors);
    }
    finally
    {
        DisposeClientPool(clients);
    }
}

static async Task BenchHttpContinuousStreamAsync(
    string label,
    string url,
    HttpVersion ver,
    int durationSec,
    int concurrency,
    Action<string, double, string, double, long> emit)
{
    int poolSize = ver == HttpVersion.H11 ? 1 : Math.Min(concurrency, 8);
    var clients = CreateClientPool(ver, poolSize);
    long bytes = 0, errors = 0;

    try
    {
        using var cts = new CancellationTokenSource();
        var startGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int connected = 0;

        var tasks = Enumerable.Range(0, concurrency).Select(idx => Task.Run(async () =>
        {
            var client = clients[idx % clients.Length];
            var httpVer = client.DefaultRequestVersion;
            byte[] drain = new byte[65536];

            while (!cts.IsCancellationRequested)
            {
                try
                {
                    using var req = new HttpRequestMessage(HttpMethod.Get, url)
                    {
                        Version = httpVer,
                        VersionPolicy = HttpVersionPolicy.RequestVersionExact
                    };
                    using var resp = await client.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, cts.Token);
                    if (!resp.IsSuccessStatusCode)
                    {
                        Interlocked.Increment(ref errors);
                        await Task.Delay(25, cts.Token);
                        continue;
                    }
                    using var s = await resp.Content.ReadAsStreamAsync(cts.Token);
                    if (Interlocked.Increment(ref connected) <= concurrency)
                    {
                        await startGate.Task;
                    }
                    while (!cts.IsCancellationRequested)
                    {
                        int r = await s.ReadAsync(drain, cts.Token);
                        if (r <= 0) break;
                        if (startGate.Task.IsCompleted)
                        {
                            Interlocked.Add(ref bytes, r);
                        }
                    }
                }
                catch (OperationCanceledException) { break; }
                catch
                {
                    Interlocked.Increment(ref errors);
                    try { await Task.Delay(25, cts.Token); } catch { break; }
                }
            }
        })).ToArray();

        // Wait up to 3s for streams to connect before starting the measured window
        var waitStart = Stopwatch.StartNew();
        while (Volatile.Read(ref connected) < concurrency && waitStart.ElapsedMilliseconds < 3000)
        {
            await Task.Delay(10);
        }

        var sw = Stopwatch.StartNew();
        cts.CancelAfter(TimeSpan.FromSeconds(durationSec));
        startGate.TrySetResult();
        await Task.WhenAll(tasks);
        sw.Stop();

        double sec = sw.Elapsed.TotalSeconds;
        double fps = (bytes / 64.0) / sec;
        double mbps = (bytes / (1024.0 * 1024.0)) / sec;
        Console.WriteLine($"  {label,-32} | {fps,11:N0} frm/s | {mbps,8:F2} MB/s | err={errors}");
        emit(label, fps, "frm/s", mbps, errors);
    }
    finally
    {
        DisposeClientPool(clients);
    }
}

static async Task BenchWebSocketAsync(
    string label,
    string url,
    bool streamMode,
    int durationSec,
    int concurrency,
    Action<string, double, string, double, long> emit)
{
    long msgs = 0, bytes = 0, errors = 0;
    using var cts = new CancellationTokenSource();
    var startGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    int connected = 0;

    var tasks = Enumerable.Range(0, concurrency).Select(_ => Task.Run(async () =>
    {
        byte[] buf = new byte[65536];
        byte[] ping = "PING"u8.ToArray();

        while (!cts.IsCancellationRequested)
        {
            using var ws = new ClientWebSocket();
            ws.Options.RemoteCertificateValidationCallback = (_, _, _, _) => true;
            try
            {
                await ws.ConnectAsync(new Uri(url), cts.Token);
                if (Interlocked.Increment(ref connected) <= concurrency)
                {
                    await startGate.Task;
                }

                while (ws.State == WebSocketState.Open && !cts.IsCancellationRequested)
                {
                    if (!streamMode)
                    {
                        await ws.SendAsync(ping, WebSocketMessageType.Binary, true, cts.Token);
                    }
                    int msgBytes = 0;
                    WebSocketReceiveResult res;
                    do
                    {
                        res = await ws.ReceiveAsync(buf, cts.Token);
                        if (res.MessageType == WebSocketMessageType.Close) goto nextConn;
                        msgBytes += res.Count;
                    } while (!res.EndOfMessage);

                    if (startGate.Task.IsCompleted)
                    {
                        Interlocked.Increment(ref msgs);
                        Interlocked.Add(ref bytes, msgBytes);
                    }
                }
            }
            catch (OperationCanceledException)
            {
                if (ws.State == WebSocketState.Open)
                {
                    using var closeCts = new CancellationTokenSource(200);
                    try { await ws.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "done", closeCts.Token); } catch { }
                }
                break;
            }
            catch
            {
                Interlocked.Increment(ref errors);
                try { await Task.Delay(25, cts.Token); } catch { break; }
            }
            nextConn:;
        }
    })).ToArray();

    var waitStart = Stopwatch.StartNew();
    while (Volatile.Read(ref connected) < concurrency && waitStart.ElapsedMilliseconds < 3000)
    {
        await Task.Delay(10);
    }

    var sw = Stopwatch.StartNew();
    cts.CancelAfter(TimeSpan.FromSeconds(durationSec));
    startGate.TrySetResult();
    await Task.WhenAll(tasks);
    sw.Stop();

    double sec = sw.Elapsed.TotalSeconds;
    double fps = (bytes / 64.0) / sec;
    double mbps = (bytes / (1024.0 * 1024.0)) / sec;
    Console.WriteLine($"  {label,-32} | {fps,11:N0} frm/s | {mbps,8:F2} MB/s | msgs={msgs} err={errors}");
    emit(label, fps, "frm/s", mbps, errors);
}

static async Task BenchWebTransportAsync(
    string label,
    int tlsQuicPort,
    bool streamMode,
    int durationSec,
    int concurrency,
    Action<string, double, string, double, long> emit)
{
    long ops = 0, bytes = 0, errors = 0;
    using var cts = new CancellationTokenSource();
    var startGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    int connected = 0;

    var tasks = Enumerable.Range(0, concurrency).Select(_ => Task.Run(async () =>
    {
        byte[] buf = new byte[65536];
        byte[] ping = "PING"u8.ToArray();

        while (!cts.IsCancellationRequested)
        {
            try
            {
                await using var wt = await WebTransportClient.ConnectAsync("127.0.0.1", tlsQuicPort, "/wt", cts.Token);
                await using var stream = await wt.OpenBidiStreamAsync(cts.Token);

                if (streamMode)
                {
                    await stream.WriteAsync("STREAM"u8.ToArray(), cts.Token);
                    if (Interlocked.Increment(ref connected) <= concurrency)
                    {
                        await startGate.Task;
                    }
                    while (!cts.IsCancellationRequested)
                    {
                        int r = await stream.ReadAsync(buf, cts.Token);
                        if (r <= 0) break;
                        if (startGate.Task.IsCompleted)
                        {
                            Interlocked.Increment(ref ops);
                            Interlocked.Add(ref bytes, r);
                        }
                    }
                }
                else
                {
                    if (Interlocked.Increment(ref connected) <= concurrency)
                    {
                        await startGate.Task;
                    }
                    while (!cts.IsCancellationRequested)
                    {
                        await stream.WriteAsync(ping, cts.Token);
                        int n = await ReadExactAtLeastAsync(stream, buf, 64, cts.Token);
                        if (n < 64) break;
                        if (startGate.Task.IsCompleted)
                        {
                            Interlocked.Increment(ref ops);
                            Interlocked.Add(ref bytes, n);
                        }
                    }
                }
            }
            catch (OperationCanceledException) { break; }
            catch
            {
                Interlocked.Increment(ref errors);
                try { await Task.Delay(25, cts.Token); } catch { break; }
            }
        }
    })).ToArray();

    var waitStart = Stopwatch.StartNew();
    while (Volatile.Read(ref connected) < concurrency && waitStart.ElapsedMilliseconds < 4000)
    {
        await Task.Delay(10);
    }

    var sw = Stopwatch.StartNew();
    cts.CancelAfter(TimeSpan.FromSeconds(durationSec));
    startGate.TrySetResult();
    await Task.WhenAll(tasks);
    sw.Stop();

    double sec = sw.Elapsed.TotalSeconds;
    double fps = (bytes / 64.0) / sec;
    double mbps = (bytes / (1024.0 * 1024.0)) / sec;
    Console.WriteLine($"  {label,-32} | {fps,11:N0} frm/s | {mbps,8:F2} MB/s | ops={ops} err={errors}");
    emit(label, fps, "frm/s", mbps, errors);
}

static byte[] BuildGrpcSingleFrame(ReadOnlySpan<byte> payload)
{
    byte[] buf = new byte[5 + payload.Length];
    buf[0] = 0;
    System.Buffers.Binary.BinaryPrimitives.WriteInt32BigEndian(buf.AsSpan(1, 4), payload.Length);
    payload.CopyTo(buf.AsSpan(5));
    return buf;
}

static byte[] BuildGrpcBatch(int frames)
{
    const int frameSize = 69;
    byte[] buf = new byte[frames * frameSize];
    for (int i = 0; i < frames; i++)
    {
        int off = i * frameSize;
        buf[off] = 0;
        buf[off + 4] = 64;
    }
    return buf;
}

static async Task BenchGrpcUnaryAsync(
    string label,
    string url,
    int durationSec,
    int concurrency,
    Action<string, double, string, double, long> emit)
{
    var clients = CreateClientPool(HttpVersion.H20, Math.Min(concurrency, 8));
    byte[] reqPayload = BuildGrpcSingleFrame(new byte[64]);
    long reqs = 0, bytes = 0, errors = 0;

    try
    {
        foreach (var c in clients)
        {
            try
            {
                using var wReq = new HttpRequestMessage(HttpMethod.Post, url)
                {
                    Version = System.Net.HttpVersion.Version20,
                    VersionPolicy = HttpVersionPolicy.RequestVersionExact,
                    Content = new ByteArrayContent(reqPayload)
                };
                wReq.Content.Headers.TryAddWithoutValidation("content-type", "application/grpc");
                using var w = await c.SendAsync(wReq);
                await w.Content.ReadAsByteArrayAsync();
            }
            catch { }
        }

        using var cts = new CancellationTokenSource();
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var tasks = Enumerable.Range(0, concurrency).Select(idx => Task.Run(async () =>
        {
            var client = clients[idx % clients.Length];
            byte[] drain = new byte[1024];
            await ready.Task;
            while (!cts.IsCancellationRequested)
            {
                try
                {
                    using var req = new HttpRequestMessage(HttpMethod.Post, url)
                    {
                        Version = System.Net.HttpVersion.Version20,
                        VersionPolicy = HttpVersionPolicy.RequestVersionExact,
                        Content = new ByteArrayContent(reqPayload)
                    };
                    req.Content.Headers.TryAddWithoutValidation("content-type", "application/grpc");
                    using var resp = await client.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, cts.Token);
                    if (!resp.IsSuccessStatusCode) { Interlocked.Increment(ref errors); continue; }
                    using var s = await resp.Content.ReadAsStreamAsync(cts.Token);
                    int total = 0;
                    while (true)
                    {
                        int r = await s.ReadAsync(drain, cts.Token);
                        if (r == 0) break;
                        total += r;
                    }
                    Interlocked.Increment(ref reqs);
                    Interlocked.Add(ref bytes, total);
                }
                catch (OperationCanceledException) { break; }
                catch { Interlocked.Increment(ref errors); }
            }
        })).ToArray();

        var sw = Stopwatch.StartNew();
        cts.CancelAfter(TimeSpan.FromSeconds(durationSec));
        ready.SetResult();
        await Task.WhenAll(tasks);
        sw.Stop();

        double sec = sw.Elapsed.TotalSeconds;
        double rps = reqs / sec;
        double mbps = (bytes / (1024.0 * 1024.0)) / sec;
        Console.WriteLine($"  {label,-32} | {rps,11:N0} req/s | {mbps,8:F2} MB/s | err={errors}");
        emit(label, rps, "req/s", mbps, errors);
    }
    finally
    {
        DisposeClientPool(clients);
    }
}

static async Task BenchGrpcServerStreamAsync(
    string label,
    string url,
    int durationSec,
    int concurrency,
    Action<string, double, string, double, long> emit)
{
    var clients = CreateClientPool(HttpVersion.H20, Math.Min(concurrency, 8));
    byte[] reqPayload = BuildGrpcSingleFrame(new byte[64]);
    long bytes = 0, errors = 0;

    try
    {
        using var cts = new CancellationTokenSource();
        var startGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int connected = 0;

        var tasks = Enumerable.Range(0, concurrency).Select(idx => Task.Run(async () =>
        {
            var client = clients[idx % clients.Length];
            byte[] drain = new byte[65536];
            while (!cts.IsCancellationRequested)
            {
                try
                {
                    using var req = new HttpRequestMessage(HttpMethod.Post, url)
                    {
                        Version = System.Net.HttpVersion.Version20,
                        VersionPolicy = HttpVersionPolicy.RequestVersionExact,
                        Content = new ByteArrayContent(reqPayload)
                    };
                    req.Content.Headers.TryAddWithoutValidation("content-type", "application/grpc");
                    using var resp = await client.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, cts.Token);
                    if (!resp.IsSuccessStatusCode) { Interlocked.Increment(ref errors); await Task.Delay(25, cts.Token); continue; }
                    using var s = await resp.Content.ReadAsStreamAsync(cts.Token);
                    if (Interlocked.Increment(ref connected) <= concurrency) await startGate.Task;
                    while (!cts.IsCancellationRequested)
                    {
                        int r = await s.ReadAsync(drain, cts.Token);
                        if (r <= 0) break;
                        if (startGate.Task.IsCompleted) Interlocked.Add(ref bytes, r);
                    }
                }
                catch (OperationCanceledException) { break; }
                catch { Interlocked.Increment(ref errors); try { await Task.Delay(25, cts.Token); } catch { break; } }
            }
        })).ToArray();

        var waitStart = Stopwatch.StartNew();
        while (Volatile.Read(ref connected) < concurrency && waitStart.ElapsedMilliseconds < 3000) await Task.Delay(10);

        var sw = Stopwatch.StartNew();
        cts.CancelAfter(TimeSpan.FromSeconds(durationSec));
        startGate.TrySetResult();
        await Task.WhenAll(tasks);
        sw.Stop();

        double sec = sw.Elapsed.TotalSeconds;
        double fps = (bytes / 69.0) / sec;
        double mbps = (bytes / (1024.0 * 1024.0)) / sec;
        Console.WriteLine($"  {label,-32} | {fps,11:N0} frm/s | {mbps,8:F2} MB/s | err={errors}");
        emit(label, fps, "frm/s", mbps, errors);
    }
    finally
    {
        DisposeClientPool(clients);
    }
}

static async Task BenchGrpcClientStreamAsync(
    string label,
    string url,
    int durationSec,
    int concurrency,
    Action<string, double, string, double, long> emit)
{
    var clients = CreateClientPool(HttpVersion.H20, Math.Min(concurrency, 8));
    byte[] batch = BuildGrpcBatch(64); // 64 * 69 = 4,416 bytes per flush
    long rpcs = 0, bytes = 0, errors = 0;

    try
    {
        using var cts = new CancellationTokenSource();
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var tasks = Enumerable.Range(0, concurrency).Select(idx => Task.Run(async () =>
        {
            var client = clients[idx % clients.Length];
            await ready.Task;
            while (!cts.IsCancellationRequested)
            {
                try
                {
                    // Send 16 batches (1,024 gRPC frames) per completed ClientStream RPC so every frame is acked by server
                    var content = new GrpcPushContent(async (stream, ct) =>
                    {
                        for (int b = 0; b < 16 && !ct.IsCancellationRequested; b++)
                        {
                            await stream.WriteAsync(batch, ct);
                        }
                        await stream.FlushAsync(ct);
                    });
                    using var req = new HttpRequestMessage(HttpMethod.Post, url)
                    {
                        Version = System.Net.HttpVersion.Version20,
                        VersionPolicy = HttpVersionPolicy.RequestVersionExact,
                        Content = content
                    };
                    using var resp = await client.SendAsync(req, HttpCompletionOption.ResponseContentRead, cts.Token);
                    if (!resp.IsSuccessStatusCode)
                    {
                        Interlocked.Increment(ref errors);
                        continue;
                    }
                    await resp.Content.ReadAsByteArrayAsync(cts.Token);
                    Interlocked.Increment(ref rpcs);
                    Interlocked.Add(ref bytes, 16L * batch.Length);
                }
                catch (OperationCanceledException) { break; }
                catch { Interlocked.Increment(ref errors); }
            }
        })).ToArray();

        var sw = Stopwatch.StartNew();
        cts.CancelAfter(TimeSpan.FromSeconds(durationSec));
        ready.SetResult();
        await Task.WhenAll(tasks);
        sw.Stop();

        double sec = sw.Elapsed.TotalSeconds;
        double fps = (bytes / 69.0) / sec;
        double mbps = (bytes / (1024.0 * 1024.0)) / sec;
        Console.WriteLine($"  {label,-32} | {fps,11:N0} frm/s | {mbps,8:F2} MB/s | rpcs={rpcs} err={errors}");
        emit(label, fps, "frm/s", mbps, errors);
    }
    finally
    {
        DisposeClientPool(clients);
    }
}

static async Task BenchGrpcBidiStreamAsync(
    string label,
    string url,
    int durationSec,
    int concurrency,
    Action<string, double, string, double, long> emit)
{
    var clients = CreateClientPool(HttpVersion.H20, Math.Min(concurrency, 8));
    byte[] batch = BuildGrpcBatch(64);
    long bytes = 0, errors = 0;

    try
    {
        using var cts = new CancellationTokenSource();
        var startGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int connected = 0;

        var tasks = Enumerable.Range(0, concurrency).Select(idx => Task.Run(async () =>
        {
            var client = clients[idx % clients.Length];
            byte[] drain = new byte[65536];
            while (!cts.IsCancellationRequested)
            {
                using var reqCts = CancellationTokenSource.CreateLinkedTokenSource(cts.Token);
                try
                {
                    var content = new GrpcPushContent(async (stream, ct) =>
                    {
                        await startGate.Task.WaitAsync(ct);
                        while (!ct.IsCancellationRequested)
                        {
                            await stream.WriteAsync(batch, ct);
                            if (startGate.Task.IsCompleted) Interlocked.Add(ref bytes, batch.Length);
                        }
                    });
                    using var req = new HttpRequestMessage(HttpMethod.Post, url)
                    {
                        Version = System.Net.HttpVersion.Version20,
                        VersionPolicy = HttpVersionPolicy.RequestVersionExact,
                        Content = content
                    };
                    using var resp = await client.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, reqCts.Token);
                    if (!resp.IsSuccessStatusCode) { Interlocked.Increment(ref errors); await Task.Delay(25, cts.Token); continue; }
                    using var s = await resp.Content.ReadAsStreamAsync(reqCts.Token);
                    if (Interlocked.Increment(ref connected) <= concurrency) await startGate.Task.WaitAsync(reqCts.Token);
                    while (!reqCts.IsCancellationRequested)
                    {
                        int r = await s.ReadAsync(drain, reqCts.Token);
                        if (r <= 0) break;
                        if (startGate.Task.IsCompleted) Interlocked.Add(ref bytes, r);
                    }
                }
                catch (OperationCanceledException) when (cts.IsCancellationRequested) { break; }
                catch (OperationCanceledException) { }
                catch { Interlocked.Increment(ref errors); try { await Task.Delay(25, cts.Token); } catch { break; } }
                finally { reqCts.Cancel(); }
            }
        })).ToArray();

        var waitStart = Stopwatch.StartNew();
        while (Volatile.Read(ref connected) < concurrency && waitStart.ElapsedMilliseconds < 3000) await Task.Delay(10);

        var sw = Stopwatch.StartNew();
        cts.CancelAfter(TimeSpan.FromSeconds(durationSec));
        startGate.TrySetResult();
        await Task.WhenAll(tasks);
        sw.Stop();

        double sec = sw.Elapsed.TotalSeconds;
        double fps = (bytes / 69.0) / sec;
        double mbps = (bytes / (1024.0 * 1024.0)) / sec;
        Console.WriteLine($"  {label,-32} | {fps,11:N0} frm/s | {mbps,8:F2} MB/s | err={errors}");
        emit(label, fps, "frm/s", mbps, errors);
    }
    finally
    {
        DisposeClientPool(clients);
    }
}

static async Task<int> ReadExactAtLeastAsync(Stream s, byte[] buf, int minBytes, CancellationToken ct)
{
    int total = 0;
    while (total < minBytes)
    {
        int n = await s.ReadAsync(buf.AsMemory(total, buf.Length - total), ct);
        if (n <= 0) break;
        total += n;
    }
    return total;
}

enum HttpVersion { H11, H20, H30 }

sealed class GrpcPushContent : HttpContent
{
    private readonly Func<Stream, CancellationToken, Task> _writer;

    public GrpcPushContent(Func<Stream, CancellationToken, Task> writer)
    {
        _writer = writer;
        Headers.TryAddWithoutValidation("content-type", "application/grpc");
    }

    protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context) =>
        _writer(stream, CancellationToken.None);

    protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context, CancellationToken cancellationToken) =>
        _writer(stream, cancellationToken);

    protected override bool TryComputeLength(out long length)
    {
        length = -1;
        return false;
    }
}

sealed class WebTransportClient : IAsyncDisposable
{
    private readonly QuicConnection _conn;
    private readonly QuicStream _controlStream;
    private readonly QuicStream _connectStream;

    public long SessionId => _connectStream.Id;

    private WebTransportClient(QuicConnection conn, QuicStream controlStream, QuicStream connectStream)
    {
        _conn = conn;
        _controlStream = controlStream;
        _connectStream = connectStream;
    }

    public static async Task<WebTransportClient> ConnectAsync(string host, int port, string path, CancellationToken ct)
    {
        QuicConnection? conn = null;
        QuicStream? control = null;
        QuicStream? connectStream = null;

        try
        {
            conn = await QuicConnection.ConnectAsync(new QuicClientConnectionOptions
            {
                RemoteEndPoint = new IPEndPoint(IPAddress.Parse(host), port),
                DefaultStreamErrorCode = 0x100,
                DefaultCloseErrorCode = 0x100,
                MaxInboundUnidirectionalStreams = 16,
                MaxInboundBidirectionalStreams = 16,
                ClientAuthenticationOptions = new SslClientAuthenticationOptions
                {
                    ApplicationProtocols = [new SslApplicationProtocol("h3")],
                    RemoteCertificateValidationCallback = (_, _, _, _) => true
                }
            }, ct);

            control = await conn.OpenOutboundStreamAsync(QuicStreamType.Unidirectional, ct);
            await control.WriteAsync(BuildControlSettingsPacket(), ct);

            connectStream = await conn.OpenOutboundStreamAsync(QuicStreamType.Bidirectional, ct);
            await connectStream.WriteAsync(BuildExtendedConnectHeaders($"{host}:{port}", path), ct);

            byte[] respBuf = new byte[2048];
            int filled = 0;
            while (filled < respBuf.Length)
            {
                int n = await connectStream.ReadAsync(respBuf.AsMemory(filled, respBuf.Length - filled), ct);
                if (n <= 0) throw new IOException("WebTransport CONNECT closed before response.");
                filled += n;

                int offset = 0;
                if (TryReadVarInt(respBuf, filled, ref offset, out long frameType) &&
                    TryReadVarInt(respBuf, filled, ref offset, out long frameLen))
                {
                    if (frameType != 0x01 || frameLen <= 0)
                        throw new IOException($"Unexpected HTTP/3 frame on CONNECT stream: type=0x{frameType:x} len={frameLen}");
                    if (filled >= offset + frameLen)
                    {
                        return new WebTransportClient(conn, control, connectStream);
                    }
                }
            }
            throw new IOException("WebTransport CONNECT HEADERS exceeded buffer.");
        }
        catch
        {
            if (connectStream is not null) { try { await connectStream.DisposeAsync(); } catch { } }
            if (control is not null) { try { await control.DisposeAsync(); } catch { } }
            if (conn is not null)
            {
                using var closeCts = new CancellationTokenSource(200);
                try { await conn.CloseAsync(0x100, closeCts.Token); } catch { }
                try { await conn.DisposeAsync(); } catch { }
            }
            throw;
        }
    }

    public async Task<QuicStream> OpenBidiStreamAsync(CancellationToken ct)
    {
        var s = await _conn.OpenOutboundStreamAsync(QuicStreamType.Bidirectional, ct);
        try
        {
            byte[] prefix = new byte[16];
            int idx = 0;
            WriteVarInt(prefix, ref idx, 0x41);
            WriteVarInt(prefix, ref idx, SessionId);
            await s.WriteAsync(prefix.AsMemory(0, idx), ct);
            return s;
        }
        catch
        {
            await s.DisposeAsync();
            throw;
        }
    }

    private static byte[] BuildControlSettingsPacket()
    {
        byte[] settingsPayload = new byte[64];
        int p = 0;
        WriteSetting(settingsPayload, ref p, 0x01, 0);
        WriteSetting(settingsPayload, ref p, 0x06, 65536);
        WriteSetting(settingsPayload, ref p, 0x07, 0);
        WriteSetting(settingsPayload, ref p, 0x08, 1);
        WriteSetting(settingsPayload, ref p, 0x33, 1);
        WriteSetting(settingsPayload, ref p, 0xffd277, 1);
        WriteSetting(settingsPayload, ref p, 0x2b603742, 1);

        byte[] packet = new byte[128];
        int i = 0;
        WriteVarInt(packet, ref i, 0x00);
        WriteVarInt(packet, ref i, 0x04);
        WriteVarInt(packet, ref i, p);
        Buffer.BlockCopy(settingsPayload, 0, packet, i, p);
        i += p;
        return packet.AsSpan(0, i).ToArray();
    }

    private static byte[] BuildExtendedConnectHeaders(string authority, string path)
    {
        byte[] qpack = new byte[256];
        int q = 0;
        qpack[q++] = 0x00;
        qpack[q++] = 0x00;

        WriteQpackLiteral(qpack, ref q, ":method", "CONNECT");
        WriteQpackLiteral(qpack, ref q, ":scheme", "https");
        WriteQpackLiteral(qpack, ref q, ":authority", authority);
        WriteQpackLiteral(qpack, ref q, ":path", path);
        WriteQpackLiteral(qpack, ref q, ":protocol", "webtransport");
        WriteQpackLiteral(qpack, ref q, "sec-webtransport-http3-draft02", "1");

        byte[] frame = new byte[q + 16];
        int f = 0;
        WriteVarInt(frame, ref f, 0x01);
        WriteVarInt(frame, ref f, q);
        Buffer.BlockCopy(qpack, 0, frame, f, q);
        f += q;
        return frame.AsSpan(0, f).ToArray();
    }

    private static void WriteQpackLiteral(byte[] buf, ref int idx, string name, string value)
    {
        byte[] n = Encoding.ASCII.GetBytes(name);
        byte[] v = Encoding.ASCII.GetBytes(value);
        if (n.Length < 7)
        {
            buf[idx++] = (byte)(0x20 | n.Length);
        }
        else
        {
            buf[idx++] = 0x27;
            int rem = n.Length - 7;
            while (rem >= 128) { buf[idx++] = (byte)((rem & 0x7f) | 0x80); rem >>= 7; }
            buf[idx++] = (byte)rem;
        }
        Buffer.BlockCopy(n, 0, buf, idx, n.Length);
        idx += n.Length;

        if (v.Length < 127)
        {
            buf[idx++] = (byte)v.Length;
        }
        else
        {
            buf[idx++] = 0x7f;
            int rem = v.Length - 127;
            while (rem >= 128) { buf[idx++] = (byte)((rem & 0x7f) | 0x80); rem >>= 7; }
            buf[idx++] = (byte)rem;
        }
        Buffer.BlockCopy(v, 0, buf, idx, v.Length);
        idx += v.Length;
    }

    private static void WriteSetting(byte[] buf, ref int idx, long id, long val)
    {
        WriteVarInt(buf, ref idx, id);
        WriteVarInt(buf, ref idx, val);
    }

    private static void WriteVarInt(byte[] buf, ref int idx, long value)
    {
        if (value < 64)
        {
            buf[idx++] = (byte)value;
        }
        else if (value < 16384)
        {
            buf[idx++] = (byte)(0x40 | (value >> 8));
            buf[idx++] = (byte)value;
        }
        else if (value < 1073741824)
        {
            buf[idx++] = (byte)(0x80 | (value >> 24));
            buf[idx++] = (byte)(value >> 16);
            buf[idx++] = (byte)(value >> 8);
            buf[idx++] = (byte)value;
        }
        else
        {
            buf[idx++] = (byte)(0xc0 | (value >> 56));
            for (int shift = 48; shift >= 0; shift -= 8)
                buf[idx++] = (byte)(value >> shift);
        }
    }

    private static bool TryReadVarInt(byte[] buf, int available, ref int idx, out long value)
    {
        value = 0;
        if (idx >= available) return false;
        byte first = buf[idx];
        int len = 1 << (first >> 6);
        if (idx + len > available) return false;
        idx++;
        long val = first & 0x3f;
        for (int i = 1; i < len; i++)
            val = (val << 8) | buf[idx++];
        value = val;
        return true;
    }

    public async ValueTask DisposeAsync()
    {
        try { await _connectStream.DisposeAsync(); } catch { }
        try { await _controlStream.DisposeAsync(); } catch { }
        using var closeCts = new CancellationTokenSource(250);
        try { await _conn.CloseAsync(0x100, closeCts.Token); } catch { }
        try { await _conn.DisposeAsync(); } catch { }
    }
}
