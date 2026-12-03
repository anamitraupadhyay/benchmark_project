using System.Buffers;
using System.Buffers.Binary;
using System.Net.WebSockets;
using System.Runtime;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Text.Unicode;
using Microsoft.AspNetCore.Server.HttpSys;
using CsharpHttpSysNative;

if (!OperatingSystem.IsWindows())
{
    Console.WriteLine("[C# HTTP.sys NativeAlloc] Skipped on non-Windows OS: Microsoft.AspNetCore.Server.HttpSys requires Windows.");
    return 0;
}
else
{
    return await HttpSysNativeHost.RunAsync(args);
}

[SupportedOSPlatform("windows")]
static class HttpSysNativeHost
{
    public static async Task<int> RunAsync(string[] args)
    {
        GCSettings.LatencyMode = GCLatencyMode.SustainedLowLatency;

        int http1Port = args.Length > 0 && int.TryParse(args[0], out int p1) ? p1 : 9089;
        int tlsPort = args.Length > 1 && int.TryParse(args[1], out int p2) ? p2 : 9449;
        bool httpOnlyArg = args.Any(a => string.Equals(a, "--http-only", StringComparison.OrdinalIgnoreCase));

        using var spmc = new NativeSpmcRingBuffer(capacity: 65536);
        using var slabPool = new NativeSlabPool(slabSize: 16384, prewarm: 256);

        // 64-byte cache-line isolated unmanaged counters: [0]=http, [8]=ws, [16]=bytes, [24]=errors
        nint metricsAddr;
        unsafe
        {
            metricsAddr = (nint)NativeMemory.AlignedAlloc(256, 64);
            NativeMemory.Clear((void*)metricsAddr, 256);
        }

        spmc.Start();

        WebApplication? app = null;
        Task? metricsTask = null;

        try
        {
            var modes = httpOnlyArg || tlsPort <= 0
                ? new[]
                {
                    new[] { $"http://127.0.0.1:{http1Port}/" },
                    new[] { $"http://localhost:{http1Port}/" }
                }
                : new[]
                {
                    new[] { $"http://127.0.0.1:{http1Port}/", $"https://127.0.0.1:{tlsPort}/" },
                    new[] { $"http://127.0.0.1:{http1Port}/" },
                    new[] { $"http://localhost:{http1Port}/" }
                };

            Exception? lastBindError = null;
            string[] activePrefixes = Array.Empty<string>();

            foreach (var prefixes in modes)
            {
                var candidate = BuildHttpSysApp(args, prefixes, spmc, slabPool, metricsAddr);
                try
                {
                    await candidate.StartAsync();
                    app = candidate;
                    activePrefixes = prefixes;
                    break;
                }
                catch (Exception ex) when (ex is HttpSysException || ex is UnauthorizedAccessException)
                {
                    lastBindError = ex;
                    Console.WriteLine($"[C# HTTP.sys NativeAlloc] Prefix bind retry ({string.Join(", ", prefixes)}): {ex.Message}");
                    await candidate.DisposeAsync();
                }
                catch
                {
                    await candidate.DisposeAsync();
                    throw;
                }
            }

            if (app is null)
            {
                Console.Error.WriteLine($"[C# HTTP.sys NativeAlloc] Failed to bind any HTTP.sys prefix: {lastBindError?.Message}");
                return 1;
            }

            Console.WriteLine(
                $"C# HTTP.sys NativeAlloc listening: {string.Join(" | ", activePrefixes)} " +
                $"(UnsafePreferInlineScheduling=true, EnableKernelResponseBuffering=true, MaxAccepts={Math.Max(128, Environment.ProcessorCount * 16)})");

            var stoppingToken = app.Lifetime.ApplicationStopping;
            metricsTask = Task.Run(async () =>
            {
                long prevProd = 0, prevHttp = 0, prevWs = 0, prevBytes = 0;
                while (!stoppingToken.IsCancellationRequested)
                {
                    try { await Task.Delay(1000, stoppingToken); }
                    catch (OperationCanceledException) { break; }

                    var st = spmc.GetStats();
                    long h, w, b, e;
                    unsafe
                    {
                        long* m = (long*)metricsAddr;
                        h = Volatile.Read(ref m[0]);
                        w = Volatile.Read(ref m[8]);
                        b = Volatile.Read(ref m[16]);
                        e = Volatile.Read(ref m[24]);
                    }

                    Console.WriteLine(
                        $"[C# HTTP.SYS NATIVE] SPMC Prod: {st.Produced - prevProd}/s | " +
                        $"HTTP: {h - prevHttp}/s | WS: {w - prevWs}/s | " +
                        $"Bandwidth: {(b - prevBytes) / (1024.0 * 1024.0):F2} MB/s | Err: {e}");

                    prevProd = st.Produced;
                    prevHttp = h;
                    prevWs = w;
                    prevBytes = b;
                }
            }, CancellationToken.None);

            await app.WaitForShutdownAsync();
            return 0;
        }
        finally
        {
            if (app is not null)
            {
                try { await app.DisposeAsync(); } catch { }
            }
            if (metricsTask is not null)
            {
                try { await metricsTask; } catch { }
            }
            spmc.Stop();
            unsafe
            {
                nint ptr = metricsAddr;
                metricsAddr = 0;
                if (ptr != 0)
                {
                    NativeMemory.AlignedFree((void*)ptr);
                }
            }
        }
    }

    private static WebApplication BuildHttpSysApp(
        string[] args,
        string[] urlPrefixes,
        NativeSpmcRingBuffer spmc,
        NativeSlabPool slabPool,
        nint metricsAddr)
    {
        var builder = WebApplication.CreateBuilder(args);
        builder.Logging.ClearProviders();

        builder.WebHost.UseHttpSys(options =>
        {
            options.Authentication.Schemes = AuthenticationSchemes.None;
            options.AllowSynchronousIO = true;
            options.EnableKernelResponseBuffering = true;
            options.UnsafePreferInlineScheduling = true;
            options.MaxAccepts = Math.Max(128, Environment.ProcessorCount * 16);
            options.RequestQueueLimit = 10000;
            options.MaxConnections = null;
            options.MaxRequestBodySize = null;
            options.ThrowWriteExceptions = false;
            options.Http503Verbosity = Http503VerbosityLevel.Limited;

            foreach (var prefix in urlPrefixes)
            {
                options.UrlPrefixes.Add(prefix);
            }
        });

        var app = builder.Build();
        app.UseWebSockets(new WebSocketOptions { KeepAliveInterval = TimeSpan.FromSeconds(30) });

        app.Run(context =>
        {
            string path = context.Request.Path.Value ?? "/";

            if (path == "/ws")
                return HandleWebSocketAsync(context, spmc, slabPool, metricsAddr);
            if (path == "/spmc/stream")
                return HandleHttpBurstAsync(context, spmc, slabPool, metricsAddr);
            if (path.StartsWith("/spmc.SpmcService/", StringComparison.Ordinal))
                return HandleGrpcAsync(context, path, spmc, slabPool, metricsAddr);
            if (path == "/metrics")
                return HandleMetricsAsync(context, spmc, metricsAddr);

            if (context.RequestAborted.IsCancellationRequested)
                return Task.CompletedTask;

            context.Response.StatusCode = StatusCodes.Status200OK;
            context.Response.ContentType = "application/octet-stream";
            context.Response.ContentLength = NativeSpmcRingBuffer.SlotPayloadSize;

            var writer = context.Response.BodyWriter;
            Span<byte> span = writer.GetSpan(NativeSpmcRingBuffer.SlotPayloadSize);
            try
            {
                spmc.ReadLatestToSpan(span, context.RequestAborted);
            }
            catch (OperationCanceledException)
            {
                return Task.CompletedTask;
            }
            writer.Advance(NativeSpmcRingBuffer.SlotPayloadSize);
            spmc.RecordConsumed(1);

            unsafe
            {
                long* m = (long*)metricsAddr;
                Interlocked.Increment(ref m[0]);
                Interlocked.Add(ref m[16], NativeSpmcRingBuffer.SlotPayloadSize);
            }

            var flush = writer.FlushAsync(context.RequestAborted);
            return flush.IsCompletedSuccessfully ? Task.CompletedTask : flush.AsTask();
        });

        return app;
    }

    private static Task HandleMetricsAsync(HttpContext context, NativeSpmcRingBuffer spmc, nint metricsAddr)
    {
        var st = spmc.GetStats();
        long h, w, b, e;
        unsafe
        {
            long* m = (long*)metricsAddr;
            h = Volatile.Read(ref m[0]);
            w = Volatile.Read(ref m[8]);
            b = Volatile.Read(ref m[16]);
            e = Volatile.Read(ref m[24]);
        }

        context.Response.StatusCode = StatusCodes.Status200OK;
        context.Response.ContentType = "application/json";
        Span<byte> buf = context.Response.BodyWriter.GetSpan(512);
        if (Utf8.TryWrite(buf, $"{{\"server\":\"csharp_httpsys_native\",\"spmc_published\":{st.Published},\"spmc_consumed\":{st.Consumed},\"spmc_lapped\":{st.Lapped},\"http_requests\":{h},\"ws_messages\":{w},\"bytes_sent\":{b},\"errors\":{e}}}\n", out int written))
        {
            context.Response.BodyWriter.Advance(written);
        }
        return context.Response.BodyWriter.FlushAsync(context.RequestAborted).AsTask();
    }

    private static async Task HandleHttpBurstAsync(
        HttpContext context,
        NativeSpmcRingBuffer spmc,
        NativeSlabPool slabPool,
        nint metricsAddr)
    {
        bool continuous = string.Equals(context.Request.Query["mode"], "continuous", StringComparison.OrdinalIgnoreCase)
            || string.Equals(context.Request.Query["mode"], "stream", StringComparison.OrdinalIgnoreCase);

        int count = 1000;
        if (!continuous && int.TryParse(context.Request.Query["count"], out int parsed))
        {
            if (parsed <= 0)
                continuous = true;
            else
                count = Math.Clamp(parsed, 1, 1_000_000);
        }

        context.Response.StatusCode = StatusCodes.Status200OK;
        context.Response.ContentType = "application/octet-stream";
        if (!continuous)
            context.Response.ContentLength = (long)count * NativeSpmcRingBuffer.SlotPayloadSize;

        unsafe { Interlocked.Increment(ref ((long*)metricsAddr)[0]); }

        var slab = slabPool.Rent();
        var writer = context.Response.BodyWriter;
        long cursor = 0;
        int sent = 0;
        int emptyReads = 0;
        const int maxBatch = 256;

        try
        {
            while ((continuous || sent < count) && !context.RequestAborted.IsCancellationRequested)
            {
                int batchLimit = continuous ? maxBatch : Math.Min(maxBatch, count - sent);
                int read;
                unsafe { read = spmc.ReadNextBatchToPtr(ref cursor, slab.Pointer, batchLimit); }

                if (read == 0)
                {
                    if (++emptyReads < 8)
                        Thread.SpinWait(32);
                    else
                        await Task.Delay(1, context.RequestAborted);
                    continue;
                }
                emptyReads = 0;

                int bytes = read * NativeSpmcRingBuffer.SlotPayloadSize;
                Span<byte> dst = writer.GetSpan(bytes);
                slab.GetSpan().Slice(0, bytes).CopyTo(dst);
                writer.Advance(bytes);

                var flush = await writer.FlushAsync(context.RequestAborted);
                sent += read;
                spmc.RecordConsumed(read);

                unsafe { Interlocked.Add(ref ((long*)metricsAddr)[16], bytes); }
                if (flush.IsCompleted || flush.IsCanceled) break;
            }
        }
        catch (OperationCanceledException) { }
        catch (IOException) { }
        finally
        {
            slabPool.Return(slab);
        }
    }

    private static async Task HandleWebSocketAsync(
        HttpContext context,
        NativeSpmcRingBuffer spmc,
        NativeSlabPool slabPool,
        nint metricsAddr)
    {
        if (!context.WebSockets.IsWebSocketRequest)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        using WebSocket ws = await context.WebSockets.AcceptWebSocketAsync();
        bool firehose = string.Equals(context.Request.Query["mode"], "stream", StringComparison.OrdinalIgnoreCase);

        var slab = slabPool.Rent();
        try
        {
            if (firehose)
            {
                await RunWsStreamAsync(ws, slab, spmc, metricsAddr, context.RequestAborted);
                return;
            }

            var recvMem = slab.Memory.Slice(0, 256);
            var sendMem = slab.Memory.Slice(256, NativeSpmcRingBuffer.SlotPayloadSize);

            while (ws.State == WebSocketState.Open && !context.RequestAborted.IsCancellationRequested)
            {
                int msgLen = 0;
                ValueWebSocketReceiveResult res;
                do
                {
                    int rem = 256 - msgLen;
                    var targetMem = rem > 0 ? recvMem.Slice(msgLen, rem) : recvMem;
                    res = await ws.ReceiveAsync(targetMem, context.RequestAborted);
                    if (res.MessageType == WebSocketMessageType.Close)
                    {
                        if (ws.State == WebSocketState.CloseReceived || ws.State == WebSocketState.Open)
                            await ws.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "bye", CancellationToken.None);
                        return;
                    }
                    msgLen += res.Count;
                }
                while (!res.EndOfMessage && !context.RequestAborted.IsCancellationRequested);

                if (msgLen == 6 && recvMem.Span.Slice(0, 6).SequenceEqual("STREAM"u8))
                {
                    await RunWsStreamAsync(ws, slab, spmc, metricsAddr, context.RequestAborted);
                    break;
                }

                unsafe { spmc.ReadLatestToPtr(slab.Pointer + 256, context.RequestAborted); }
                await ws.SendAsync(sendMem, WebSocketMessageType.Binary, true, context.RequestAborted);
                spmc.RecordConsumed(1);

                unsafe
                {
                    long* m = (long*)metricsAddr;
                    Interlocked.Increment(ref m[8]);
                    Interlocked.Add(ref m[16], NativeSpmcRingBuffer.SlotPayloadSize);
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (WebSocketException) { }
        catch (IOException) { }
        catch { unsafe { Interlocked.Increment(ref ((long*)metricsAddr)[24]); } }
        finally
        {
            slabPool.Return(slab);
        }
    }

    private static async Task RunWsStreamAsync(
        WebSocket ws,
        NativeMemorySlab slab,
        NativeSpmcRingBuffer spmc,
        nint metricsAddr,
        CancellationToken ct)
    {
        const int batchFrames = 64;
        long cursor = 0;
        int emptyReads = 0;
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct);

        var closeTask = Task.Run(async () =>
        {
            var drain = slab.Memory.Slice(0, 128);
            try
            {
                while (ws.State == WebSocketState.Open && !linked.IsCancellationRequested)
                {
                    var r = await ws.ReceiveAsync(drain, linked.Token);
                    if (r.MessageType == WebSocketMessageType.Close)
                    {
                        linked.Cancel();
                        break;
                    }
                }
            }
            catch { linked.Cancel(); }
        }, CancellationToken.None);

        try
        {
            while (ws.State == WebSocketState.Open && !linked.IsCancellationRequested)
            {
                int read;
                unsafe { read = spmc.ReadNextBatchToPtr(ref cursor, slab.Pointer + 256, batchFrames); }
                if (read == 0)
                {
                    if (++emptyReads < 8)
                        Thread.SpinWait(32);
                    else
                        await Task.Delay(1, linked.Token);
                    continue;
                }
                emptyReads = 0;
                int bytes = read * NativeSpmcRingBuffer.SlotPayloadSize;
                await ws.SendAsync(slab.Memory.Slice(256, bytes), WebSocketMessageType.Binary, true, linked.Token);
                spmc.RecordConsumed(read);
                unsafe
                {
                    long* m = (long*)metricsAddr;
                    Interlocked.Add(ref m[8], read);
                    Interlocked.Add(ref m[16], bytes);
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (WebSocketException) { }
        catch (IOException) { }
        catch { unsafe { Interlocked.Increment(ref ((long*)metricsAddr)[24]); } }
        finally
        {
            linked.Cancel();
            await closeTask;
        }
    }

    private static async Task HandleGrpcAsync(
        HttpContext context,
        string path,
        NativeSpmcRingBuffer spmc,
        NativeSlabPool slabPool,
        nint metricsAddr)
    {
        bool isUnaryOrClient = path.EndsWith("/Unary", StringComparison.Ordinal) || path.EndsWith("/ClientStream", StringComparison.Ordinal);
        bool isServer = path.EndsWith("/ServerStream", StringComparison.Ordinal);
        bool isBidi = path.EndsWith("/BidiStream", StringComparison.Ordinal);
        if (!isUnaryOrClient && !isServer && !isBidi)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        context.Response.StatusCode = StatusCodes.Status200OK;
        context.Response.ContentType = "application/grpc";
        context.Response.DeclareTrailer("grpc-status");
        var ct = context.RequestAborted;

        try
        {
            if (isUnaryOrClient)
            {
                await DrainGrpcInputAsync(context.Request.BodyReader, metricsAddr, ct);
                SendSingleGrpcFrameNative(context.Response.BodyWriter, spmc, metricsAddr, ct);
                await context.Response.BodyWriter.FlushAsync(ct);
            }
            else if (isServer)
            {
                await DrainGrpcInputAsync(context.Request.BodyReader, metricsAddr, ct);
                await StreamGrpcFramesNativeAsync(context.Response.BodyWriter, spmc, slabPool, metricsAddr, ct);
            }
            else
            {
                using var readCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                var readTask = DrainGrpcInputAsync(context.Request.BodyReader, metricsAddr, readCts.Token);
                var writeTask = StreamGrpcFramesNativeAsync(context.Response.BodyWriter, spmc, slabPool, metricsAddr, ct);
                await writeTask;
                readCts.Cancel();
                await readTask;
            }

            if (!ct.IsCancellationRequested)
            {
                try { context.Response.AppendTrailer("grpc-status", "0"); }
                catch (InvalidOperationException) { }
            }
        }
        catch (OperationCanceledException) { }
        catch (IOException) { }
    }

    private static async Task DrainGrpcInputAsync(System.IO.Pipelines.PipeReader reader, nint metricsAddr, CancellationToken ct)
    {
        try
        {
            while (!ct.IsCancellationRequested)
            {
                var res = await reader.ReadAsync(ct);
                if (res.Buffer.Length > 0)
                {
                    unsafe { Interlocked.Add(ref ((long*)metricsAddr)[16], res.Buffer.Length); }
                }
                reader.AdvanceTo(res.Buffer.End);
                if (res.IsCompleted || res.IsCanceled) break;
            }
        }
        catch (OperationCanceledException) { }
        catch (IOException) { }
    }

    private static unsafe void SendSingleGrpcFrameNative(
        System.IO.Pipelines.PipeWriter writer,
        NativeSpmcRingBuffer spmc,
        nint metricsAddr,
        CancellationToken ct)
    {
        const int frameSize = NativeSpmcRingBuffer.SlotPayloadSize;
        const int grpcSize = 5 + frameSize;
        Span<byte> span = writer.GetSpan(grpcSize);
        span[0] = 0;
        BinaryPrimitives.WriteInt32BigEndian(span.Slice(1, 4), frameSize);
        spmc.ReadLatestToSpan(span.Slice(5, frameSize), ct);
        writer.Advance(grpcSize);
        spmc.RecordConsumed(1);
        long* m = (long*)metricsAddr;
        Interlocked.Increment(ref m[0]);
        Interlocked.Add(ref m[16], grpcSize);
    }

    private static async Task StreamGrpcFramesNativeAsync(
        System.IO.Pipelines.PipeWriter writer,
        NativeSpmcRingBuffer spmc,
        NativeSlabPool slabPool,
        nint metricsAddr,
        CancellationToken ct)
    {
        const int batchFrames = 64;
        const int frameSize = NativeSpmcRingBuffer.SlotPayloadSize;
        const int grpcSize = 5 + frameSize;
        var slab = slabPool.Rent();
        long cursor = 0;
        int emptyReads = 0;

        unsafe { Interlocked.Increment(ref ((long*)metricsAddr)[0]); }

        try
        {
            while (!ct.IsCancellationRequested)
            {
                int read;
                unsafe { read = spmc.ReadNextBatchToPtr(ref cursor, slab.Pointer, batchFrames); }
                if (read == 0)
                {
                    if (++emptyReads < 8)
                        Thread.SpinWait(32);
                    else
                        await Task.Delay(1, ct);
                    continue;
                }
                emptyReads = 0;
                int totalBytes = read * grpcSize;
                WriteGrpcBatchFromNativeSlab(writer, slab, read, frameSize, grpcSize);
                var flush = await writer.FlushAsync(ct);
                spmc.RecordConsumed(read);
                unsafe { Interlocked.Add(ref ((long*)metricsAddr)[16], totalBytes); }
                if (flush.IsCompleted || flush.IsCanceled) break;
            }
        }
        catch (OperationCanceledException) { }
        catch (IOException) { }
        finally
        {
            slabPool.Return(slab);
        }
    }

    private static unsafe void WriteGrpcBatchFromNativeSlab(
        System.IO.Pipelines.PipeWriter writer,
        NativeMemorySlab slab,
        int count,
        int frameSize,
        int grpcSize)
    {
        Span<byte> dst = writer.GetSpan(count * grpcSize);
        fixed (byte* dBase = dst)
        {
            byte* src = slab.Pointer;
            for (int i = 0; i < count; i++)
            {
                byte* d = dBase + ((nuint)i * (nuint)grpcSize);
                d[0] = 0;
                BinaryPrimitives.WriteInt32BigEndian(new Span<byte>(d + 1, 4), frameSize);
                Unsafe.CopyBlockUnaligned(d + 5, src + ((nuint)i * (nuint)frameSize), (uint)frameSize);
            }
        }
        writer.Advance(count * grpcSize);
    }
}
