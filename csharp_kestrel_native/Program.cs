using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.WebSockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text.Unicode;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using CsharpKestrelNative;

AppContext.SetSwitch("Microsoft.AspNetCore.Server.Kestrel.Experimental.WebTransportAndH3Datagrams", true);

int http1Port = args.Length > 0 && int.TryParse(args[0], out int p1) ? p1 : 9082;
int h2cPort = args.Length > 1 && int.TryParse(args[1], out int p2) ? p2 : 9182;
int tlsQuicPort = args.Length > 2 && int.TryParse(args[2], out int p3) ? p3 : 9442;

using var cert = NativeCertFactory.Create("localhost");
var spmc = new NativeSpmcRingBuffer(capacity: 65536);
var slabPool = new NativeSlabPool(slabSize: 16384, prewarm: 256);

// 64-byte cache-line isolated unmanaged counters: [0]=http, [8]=ws, [16]=wt, [24]=bytes, [32]=errors
nint metricsAddr;
unsafe
{
    metricsAddr = (nint)NativeMemory.AlignedAlloc(320, 64);
    NativeMemory.Clear((void*)metricsAddr, 320);
}

var builder = WebApplication.CreateBuilder(args);
builder.Logging.ClearProviders();
builder.WebHost.ConfigureKestrel(options =>
{
    options.AddServerHeader = false;
    options.AllowResponseHeaderCompression = false;
    options.Limits.MaxConcurrentConnections = null;
    options.Limits.MaxConcurrentUpgradedConnections = null;
    options.Limits.Http2.MaxStreamsPerConnection = 1000;
    options.Limits.Http2.InitialConnectionWindowSize = 16 * 1024 * 1024;
    options.Limits.Http2.InitialStreamWindowSize = 4 * 1024 * 1024;

    options.Listen(IPAddress.Any, http1Port, listen => listen.Protocols = HttpProtocols.Http1);
    options.Listen(IPAddress.Any, h2cPort, listen => listen.Protocols = HttpProtocols.Http2);
    options.Listen(IPAddress.Any, tlsQuicPort, listen =>
    {
        listen.Protocols = HttpProtocols.Http1AndHttp2AndHttp3;
        listen.UseHttps(cert);
    });
});

var app = builder.Build();
app.UseWebSockets(new WebSocketOptions { KeepAliveInterval = TimeSpan.FromSeconds(30) });
spmc.Start();

var stoppingToken = app.Lifetime.ApplicationStopping;
var metricsTask = Task.Run(async () =>
{
    long prevProd = 0, prevHttp = 0, prevWs = 0, prevWt = 0, prevBytes = 0;
    while (!stoppingToken.IsCancellationRequested)
    {
        try { await Task.Delay(1000, stoppingToken); }
        catch (OperationCanceledException) { break; }

        var st = spmc.GetStats();
        long h, w, t, b, e;
        unsafe
        {
            long* m = (long*)metricsAddr;
            h = Volatile.Read(ref m[0]);
            w = Volatile.Read(ref m[8]);
            t = Volatile.Read(ref m[16]);
            b = Volatile.Read(ref m[24]);
            e = Volatile.Read(ref m[32]);
        }

        Console.WriteLine(
            $"[C# KESTREL NATIVE] SPMC Prod: {st.Produced - prevProd}/s | " +
            $"HTTP: {h - prevHttp}/s | WS: {w - prevWs}/s | WT: {t - prevWt}/s | " +
            $"Bandwidth: {(b - prevBytes) / (1024.0 * 1024.0):F2} MB/s | Err: {e}");

        prevProd = st.Produced;
        prevHttp = h;
        prevWs = w;
        prevWt = t;
        prevBytes = b;
    }
}, CancellationToken.None);

app.Run(context =>
{
    string path = context.Request.Path.Value ?? "/";

    if (path == "/ws")
        return HandleWebSocketAsync(context);
    if (path == "/wt")
        return HandleWebTransportAsync(context);
    if (path == "/spmc/stream")
        return HandleHttpBurstAsync(context);
    if (path.StartsWith("/spmc.SpmcService/", StringComparison.Ordinal))
        return HandleGrpcAsync(context, path);
    if (path == "/metrics")
        return HandleMetricsAsync(context);

    // Zero-GC-allocation hot path directly into Kestrel's PipeWriter buffer
    context.Response.StatusCode = StatusCodes.Status200OK;
    context.Response.ContentType = "application/octet-stream";
    context.Response.ContentLength = NativeSpmcRingBuffer.SlotPayloadSize;

    var writer = context.Response.BodyWriter;
    Span<byte> span = writer.GetSpan(NativeSpmcRingBuffer.SlotPayloadSize);
    spmc.ReadLatestToSpan(span, context.RequestAborted);
    writer.Advance(NativeSpmcRingBuffer.SlotPayloadSize);
    spmc.RecordConsumed(1);

    unsafe
    {
        long* m = (long*)metricsAddr;
        Interlocked.Increment(ref m[0]);
        Interlocked.Add(ref m[24], NativeSpmcRingBuffer.SlotPayloadSize);
    }

    var flush = writer.FlushAsync(context.RequestAborted);
    return flush.IsCompletedSuccessfully ? Task.CompletedTask : flush.AsTask();
});

Console.WriteLine($"C# Kestrel NativeAlloc listening: HTTP/1.1+WS :{http1Port} | h2c :{h2cPort} | HTTPS(H1/H2/H3/WSS/WebTransport) :{tlsQuicPort}");
try
{
    await app.RunAsync();
}
finally
{
    try { await metricsTask; } catch { }
    spmc.Dispose();
    slabPool.Dispose();
    unsafe
    {
        if (metricsAddr != 0)
        {
            NativeMemory.AlignedFree((void*)metricsAddr);
            metricsAddr = 0;
        }
    }
}

Task HandleMetricsAsync(HttpContext context)
{
    var st = spmc.GetStats();
    long h, w, t, b, e;
    unsafe
    {
        long* m = (long*)metricsAddr;
        h = Volatile.Read(ref m[0]);
        w = Volatile.Read(ref m[8]);
        t = Volatile.Read(ref m[16]);
        b = Volatile.Read(ref m[24]);
        e = Volatile.Read(ref m[32]);
    }

    context.Response.StatusCode = StatusCodes.Status200OK;
    context.Response.ContentType = "application/json";
    var writer = context.Response.BodyWriter;
    Span<byte> buf = writer.GetSpan(512);
    if (Utf8.TryWrite(
            buf,
            $"{{\"server\":\"csharp_kestrel_native\",\"protocol\":\"{context.Request.Protocol}\"," +
            $"\"spmc\":{{\"published\":{st.Published},\"produced\":{st.Produced},\"consumed\":{st.Consumed},\"lapped\":{st.Lapped}}}," +
            $"\"metrics\":{{\"httpRequests\":{h},\"wsMessages\":{w},\"wtMessages\":{t},\"bytesSent\":{b},\"errors\":{e}}}}}",
            out int written))
    {
        writer.Advance(written);
        var f = writer.FlushAsync(context.RequestAborted);
        return f.IsCompletedSuccessfully ? Task.CompletedTask : f.AsTask();
    }
    return Task.CompletedTask;
}

async Task HandleHttpBurstAsync(HttpContext context)
{
    bool continuous = string.Equals(context.Request.Query["mode"], "continuous", StringComparison.OrdinalIgnoreCase)
        || string.Equals(context.Request.Query["mode"], "stream", StringComparison.OrdinalIgnoreCase);

    int count = 1000;
    if (!continuous && context.Request.Query.TryGetValue("count", out var val) && int.TryParse(val, out int parsed))
    {
        if (parsed <= 0)
            continuous = true;
        else
            count = Math.Min(parsed, 1_000_000);
    }

    context.Response.StatusCode = StatusCodes.Status200OK;
    context.Response.ContentType = "application/octet-stream";
    if (!continuous)
    {
        context.Response.ContentLength = (long)count * NativeSpmcRingBuffer.SlotPayloadSize;
    }

    unsafe { Interlocked.Increment(ref ((long*)metricsAddr)[0]); }

    var writer = context.Response.BodyWriter;
    long cursor = 0;
    int sent = 0;
    int emptyReads = 0;
    const int batchFrames = 256;
    var ct = context.RequestAborted;

    try
    {
        while ((continuous || sent < count) && !ct.IsCancellationRequested)
        {
            int toRead = continuous ? batchFrames : Math.Min(batchFrames, count - sent);
            int read = FillPipeSpan(writer, ref cursor, toRead);
            if (read == 0)
            {
                if (++emptyReads < 8)
                    Thread.SpinWait(32);
                else
                    await Task.Delay(1, ct);
                continue;
            }
            emptyReads = 0;
            var flush = await writer.FlushAsync(ct);
            sent += read;
            spmc.RecordConsumed(read);
            unsafe { Interlocked.Add(ref ((long*)metricsAddr)[24], (long)read * NativeSpmcRingBuffer.SlotPayloadSize); }
            if (flush.IsCompleted || flush.IsCanceled) break;
        }
    }
    catch (OperationCanceledException) { }
    catch (IOException) { }
}

[MethodImpl(MethodImplOptions.AggressiveInlining)]
unsafe int FillPipeSpan(System.IO.Pipelines.PipeWriter writer, ref long cursor, int maxFrames)
{
    Span<byte> span = writer.GetSpan(maxFrames * NativeSpmcRingBuffer.SlotPayloadSize);
    fixed (byte* ptr = span)
    {
        int read = spmc.ReadNextBatchToPtr(ref cursor, ptr, maxFrames);
        if (read > 0)
        {
            writer.Advance(read * NativeSpmcRingBuffer.SlotPayloadSize);
        }
        return read;
    }
}

async Task HandleWebSocketAsync(HttpContext context)
{
    if (!context.WebSockets.IsWebSocketRequest)
    {
        context.Response.StatusCode = StatusCodes.Status400BadRequest;
        return;
    }

    using WebSocket ws = await context.WebSockets.AcceptWebSocketAsync();
    var slab = slabPool.Rent();
    bool streamMode = string.Equals(context.Request.Query["mode"], "stream", StringComparison.OrdinalIgnoreCase);

    try
    {
        if (streamMode)
        {
            await RunWsStreamAsync(ws, slab, context.RequestAborted);
            return;
        }

        var recvMem = slab.Memory.Slice(0, 256);
        var sendMem = slab.Memory.Slice(256, NativeSpmcRingBuffer.SlotPayloadSize);
        var ct = context.RequestAborted;

        while (ws.State == WebSocketState.Open && !ct.IsCancellationRequested)
        {
            int msgLen = 0;
            ValueWebSocketReceiveResult res;
            do
            {
                res = await ws.ReceiveAsync(recvMem.Slice(msgLen, 256 - msgLen), ct);
                if (res.MessageType == WebSocketMessageType.Close)
                {
                    try { await ws.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "bye", CancellationToken.None); }
                    catch (IOException) { }
                    catch (WebSocketException) { }
                    return;
                }
                msgLen += res.Count;
            } while (!res.EndOfMessage && msgLen < 256);

            if (msgLen == 6 && recvMem.Span.Slice(0, 6).SequenceEqual("STREAM"u8))
            {
                await RunWsStreamAsync(ws, slab, ct);
                return;
            }

            unsafe { spmc.ReadLatestToPtr(slab.Pointer + 256, ct); }
            await ws.SendAsync(sendMem, WebSocketMessageType.Binary, true, ct);
            spmc.RecordConsumed(1);
            unsafe
            {
                long* m = (long*)metricsAddr;
                Interlocked.Increment(ref m[8]);
                Interlocked.Add(ref m[24], NativeSpmcRingBuffer.SlotPayloadSize);
            }
        }
    }
    catch (OperationCanceledException) { }
    catch (WebSocketException) { }
    catch (IOException) { }
    catch { unsafe { Interlocked.Increment(ref ((long*)metricsAddr)[32]); } }
    finally
    {
        slabPool.Return(slab);
    }
}

async Task RunWsStreamAsync(WebSocket ws, NativeMemorySlab slab, CancellationToken ct)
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
                Interlocked.Add(ref m[24], bytes);
            }
        }
    }
    catch (OperationCanceledException) { }
    catch (WebSocketException) { }
    catch (IOException) { }
    catch { unsafe { Interlocked.Increment(ref ((long*)metricsAddr)[32]); } }
    finally
    {
        linked.Cancel();
        await closeTask;
    }
}

async Task HandleWebTransportAsync(HttpContext context)
{
    var wtFeature = context.Features.Get<IHttpWebTransportFeature>();
    if (wtFeature is null || !wtFeature.IsWebTransportRequest)
    {
        context.Response.StatusCode = StatusCodes.Status400BadRequest;
        return;
    }

    IWebTransportSession session = await wtFeature.AcceptAsync(context.RequestAborted);
    var activeTasks = new ConcurrentDictionary<long, Task>();
    long taskId = 0;

    void Track(Task t)
    {
        long id = Interlocked.Increment(ref taskId);
        activeTasks[id] = t;
        _ = t.ContinueWith((_, state) => activeTasks.TryRemove((long)state!, out _), id,
            CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
    }

    if (string.Equals(context.Request.Query["mode"], "stream", StringComparison.OrdinalIgnoreCase))
    {
        Track(Task.Run(() => PushWtUniAsync(session, context.RequestAborted), CancellationToken.None));
    }

    try
    {
        while (!context.RequestAborted.IsCancellationRequested)
        {
            ConnectionContext? stream = await session.AcceptStreamAsync(context.RequestAborted);
            if (stream is null) break;
            ConnectionContext accepted = stream;
            Track(Task.Run(() => HandleWtStreamAsync(accepted, context.RequestAborted), CancellationToken.None));
        }
    }
    catch (OperationCanceledException) { }
    catch (IOException) { }
    catch { unsafe { Interlocked.Increment(ref ((long*)metricsAddr)[32]); } }
    finally
    {
        if (!activeTasks.IsEmpty)
        {
            try { await Task.WhenAll(activeTasks.Values); } catch { }
        }
    }
}

async Task PushWtUniAsync(IWebTransportSession session, CancellationToken ct)
{
    var slab = slabPool.Rent();
    ConnectionContext? uni = null;
    try
    {
        uni = await session.OpenUnidirectionalStreamAsync(ct);
        if (uni is null) return;
        using var streamCts = CancellationTokenSource.CreateLinkedTokenSource(ct, uni.ConnectionClosed);
        var token = streamCts.Token;
        long cursor = 0;
        int emptyReads = 0;
        const int batchFrames = 64;

        while (!token.IsCancellationRequested)
        {
            int read;
            unsafe { read = spmc.ReadNextBatchToPtr(ref cursor, slab.Pointer, batchFrames); }
            if (read == 0)
            {
                if (++emptyReads < 8)
                    Thread.SpinWait(32);
                else
                    await Task.Delay(1, token);
                continue;
            }
            emptyReads = 0;
            int bytes = read * NativeSpmcRingBuffer.SlotPayloadSize;
            var flush = await uni.Transport.Output.WriteAsync(slab.Memory.Slice(0, bytes), token);
            spmc.RecordConsumed(read);
            unsafe
            {
                long* m = (long*)metricsAddr;
                Interlocked.Add(ref m[16], read);
                Interlocked.Add(ref m[24], bytes);
            }
            if (flush.IsCompleted || flush.IsCanceled) break;
        }
    }
    catch (OperationCanceledException) { }
    catch (IOException) { }
    catch { unsafe { Interlocked.Increment(ref ((long*)metricsAddr)[32]); } }
    finally
    {
        slabPool.Return(slab);
        if (uni is not null)
        {
            try { await uni.Transport.Output.CompleteAsync(); } catch { }
            try { await uni.DisposeAsync(); } catch { }
        }
    }
}

async Task HandleWtStreamAsync(ConnectionContext stream, CancellationToken ct)
{
    var input = stream.Transport.Input;
    var output = stream.Transport.Output;
    var slab = slabPool.Rent();
    using var streamCts = CancellationTokenSource.CreateLinkedTokenSource(ct, stream.ConnectionClosed);
    var token = streamCts.Token;

    try
    {
        while (!token.IsCancellationRequested)
        {
            var res = await input.ReadAsync(token);
            var buf = res.Buffer;
            if (buf.Length > 0)
            {
                bool wantsStream = false;
                if (buf.Length == 6)
                {
                    unsafe
                    {
                        byte* cmdPtr = slab.Pointer + 8192;
                        buf.CopyTo(new Span<byte>(cmdPtr, 6));
                        wantsStream = new ReadOnlySpan<byte>(cmdPtr, 6).SequenceEqual("STREAM"u8);
                    }
                }
                input.AdvanceTo(buf.End);

                if (wantsStream)
                {
                    long cursor = 0;
                    int emptyReads = 0;
                    const int batchFrames = 64;
                    while (!token.IsCancellationRequested)
                    {
                        int read;
                        unsafe { read = spmc.ReadNextBatchToPtr(ref cursor, slab.Pointer, batchFrames); }
                        if (read == 0)
                        {
                            if (++emptyReads < 8)
                                Thread.SpinWait(32);
                            else
                                await Task.Delay(1, token);
                            continue;
                        }
                        emptyReads = 0;
                        int bytes = read * NativeSpmcRingBuffer.SlotPayloadSize;
                        var flush = await output.WriteAsync(slab.Memory.Slice(0, bytes), token);
                        spmc.RecordConsumed(read);
                        unsafe
                        {
                            long* m = (long*)metricsAddr;
                            Interlocked.Add(ref m[16], read);
                            Interlocked.Add(ref m[24], bytes);
                        }
                        if (flush.IsCompleted || flush.IsCanceled) break;
                    }
                    break;
                }

                unsafe { spmc.ReadLatestToPtr(slab.Pointer, token); }
                var replyFlush = await output.WriteAsync(slab.Memory.Slice(0, NativeSpmcRingBuffer.SlotPayloadSize), token);
                spmc.RecordConsumed(1);
                unsafe
                {
                    long* m = (long*)metricsAddr;
                    Interlocked.Increment(ref m[16]);
                    Interlocked.Add(ref m[24], NativeSpmcRingBuffer.SlotPayloadSize);
                }
                if (replyFlush.IsCompleted || replyFlush.IsCanceled) break;
            }
            else
            {
                input.AdvanceTo(buf.End);
            }
            if (res.IsCompleted) break;
        }
    }
    catch (OperationCanceledException) { }
    catch (IOException) { }
    catch { unsafe { Interlocked.Increment(ref ((long*)metricsAddr)[32]); } }
    finally
    {
        slabPool.Return(slab);
        try { await output.CompleteAsync(); } catch { }
        try { await input.CompleteAsync(); } catch { }
        try { await stream.DisposeAsync(); } catch { }
    }
}

async Task HandleGrpcAsync(HttpContext context, string path)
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
            await DrainGrpcInputAsync(context.Request.BodyReader, ct);
            SendSingleGrpcFrameNative(context.Response.BodyWriter, ct);
            await context.Response.BodyWriter.FlushAsync(ct);
        }
        else if (isServer)
        {
            await DrainGrpcInputAsync(context.Request.BodyReader, ct);
            await StreamGrpcFramesNativeAsync(context.Response.BodyWriter, ct);
        }
        else
        {
            using var readCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var readTask = DrainGrpcInputAsync(context.Request.BodyReader, readCts.Token);
            var writeTask = StreamGrpcFramesNativeAsync(context.Response.BodyWriter, ct);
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

async Task DrainGrpcInputAsync(System.IO.Pipelines.PipeReader reader, CancellationToken ct)
{
    try
    {
        while (!ct.IsCancellationRequested)
        {
            var res = await reader.ReadAsync(ct);
            if (res.Buffer.Length > 0)
            {
                unsafe { Interlocked.Add(ref ((long*)metricsAddr)[24], res.Buffer.Length); }
            }
            reader.AdvanceTo(res.Buffer.End);
            if (res.IsCompleted || res.IsCanceled) break;
        }
    }
    catch (OperationCanceledException) { }
    catch (IOException) { }
}

unsafe void SendSingleGrpcFrameNative(System.IO.Pipelines.PipeWriter writer, CancellationToken ct)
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
    Interlocked.Add(ref m[24], grpcSize);
}

async Task StreamGrpcFramesNativeAsync(System.IO.Pipelines.PipeWriter writer, CancellationToken ct)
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
            unsafe { Interlocked.Add(ref ((long*)metricsAddr)[24], totalBytes); }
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

[MethodImpl(MethodImplOptions.AggressiveInlining)]
unsafe void WriteGrpcBatchFromNativeSlab(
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
