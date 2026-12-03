using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net.WebSockets;
using System.Text.Json;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Http.Features;

namespace CsharpKestrelOop;

public sealed class HttpEndpointHandler
{
    private readonly ISpmcBuffer _spmc;
    private readonly IServerMetrics _metrics;

    public HttpEndpointHandler(ISpmcBuffer spmc, IServerMetrics metrics)
    {
        _spmc = spmc;
        _metrics = metrics;
    }

    public async Task HandleSingleFrameAsync(HttpContext context)
    {
        byte[] buffer = ArrayPool<byte>.Shared.Rent(_spmc.SlotPayloadSize);
        try
        {
            int len = _spmc.ReadLatest(buffer, 0, context.RequestAborted);
            context.Response.StatusCode = StatusCodes.Status200OK;
            context.Response.ContentType = "application/octet-stream";
            context.Response.ContentLength = len;
            await context.Response.Body.WriteAsync(buffer.AsMemory(0, len), context.RequestAborted);
            _metrics.RecordHttpRequest(len);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    public async Task HandleBurstStreamAsync(HttpContext context)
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

        const int batchFrames = 256;
        byte[] buffer = ArrayPool<byte>.Shared.Rent(batchFrames * _spmc.SlotPayloadSize);
        try
        {
            context.Response.StatusCode = StatusCodes.Status200OK;
            context.Response.ContentType = "application/octet-stream";
            if (!continuous)
            {
                context.Response.ContentLength = (long)count * _spmc.SlotPayloadSize;
            }

            _metrics.RecordHttpRequest(0);
            long cursor = 0;
            int sent = 0;
            int emptyReads = 0;
            var ct = context.RequestAborted;

            while ((continuous || sent < count) && !ct.IsCancellationRequested)
            {
                int toRead = continuous ? batchFrames : Math.Min(batchFrames, count - sent);
                int read = _spmc.ReadNextBatch(ref cursor, buffer, toRead, out _);
                if (read == 0)
                {
                    if (++emptyReads < 8)
                        Thread.SpinWait(32);
                    else
                        await Task.Delay(1, ct);
                    continue;
                }
                emptyReads = 0;
                int bytes = read * _spmc.SlotPayloadSize;
                await context.Response.Body.WriteAsync(buffer.AsMemory(0, bytes), ct);
                sent += read;
                _metrics.RecordHttpBytes(bytes);
            }
        }
        catch (OperationCanceledException) { }
        catch (IOException) { }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    public async Task HandleMetricsAsync(HttpContext context)
    {
        var spmc = _spmc.GetStats();
        var m = _metrics.Snapshot();
        var payload = new
        {
            server = "csharp_kestrel_oop",
            protocol = context.Request.Protocol,
            spmc = new
            {
                spmc.PublishedSequence,
                spmc.ProducedTotal,
                spmc.ConsumedTotal,
                spmc.LappedTotal
            },
            metrics = new
            {
                m.HttpRequests,
                m.WsMessages,
                m.WtMessages,
                m.BytesSent,
                m.Errors
            }
        };
        context.Response.ContentType = "application/json";
        await JsonSerializer.SerializeAsync(context.Response.Body, payload, cancellationToken: context.RequestAborted);
    }
}

public sealed class WebSocketEndpointHandler
{
    private readonly ISpmcBuffer _spmc;
    private readonly IServerMetrics _metrics;

    public WebSocketEndpointHandler(ISpmcBuffer spmc, IServerMetrics metrics)
    {
        _spmc = spmc;
        _metrics = metrics;
    }

    public async Task HandleAsync(HttpContext context)
    {
        if (!context.WebSockets.IsWebSocketRequest)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            await context.Response.WriteAsync("WebSocket request expected.");
            return;
        }

        using WebSocket ws = await context.WebSockets.AcceptWebSocketAsync();
        bool streamMode = string.Equals(context.Request.Query["mode"], "stream", StringComparison.OrdinalIgnoreCase);

        if (streamMode)
        {
            await RunStreamModeAsync(ws, context.RequestAborted);
        }
        else
        {
            await RunRequestReplyModeAsync(ws, context.RequestAborted);
        }
    }

    private async Task RunRequestReplyModeAsync(WebSocket ws, CancellationToken ct)
    {
        byte[] recvBuf = ArrayPool<byte>.Shared.Rent(256);
        byte[] sendBuf = ArrayPool<byte>.Shared.Rent(_spmc.SlotPayloadSize);

        try
        {
            while (ws.State == WebSocketState.Open && !ct.IsCancellationRequested)
            {
                int msgLen = 0;
                ValueWebSocketReceiveResult result;
                do
                {
                    result = await ws.ReceiveAsync(recvBuf.AsMemory(msgLen, recvBuf.Length - msgLen), ct);
                    if (result.MessageType == WebSocketMessageType.Close)
                    {
                        try { await ws.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "bye", CancellationToken.None); }
                        catch (IOException) { }
                        catch (WebSocketException) { }
                        return;
                    }
                    msgLen += result.Count;
                } while (!result.EndOfMessage && msgLen < recvBuf.Length);

                if (msgLen == 6 && recvBuf.AsSpan(0, 6).SequenceEqual("STREAM"u8))
                {
                    await RunStreamModeAsync(ws, ct);
                    return;
                }

                int len = _spmc.ReadLatest(sendBuf, 0, ct);
                await ws.SendAsync(sendBuf.AsMemory(0, len), WebSocketMessageType.Binary, true, ct);
                _metrics.RecordWebSocketMessage(len);
            }
        }
        catch (OperationCanceledException) { }
        catch (WebSocketException) { }
        catch (IOException) { }
        catch
        {
            _metrics.RecordError();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(recvBuf);
            ArrayPool<byte>.Shared.Return(sendBuf);
        }
    }

    private async Task RunStreamModeAsync(WebSocket ws, CancellationToken ct)
    {
        const int batchFrames = 64;
        byte[] sendBuf = ArrayPool<byte>.Shared.Rent(batchFrames * _spmc.SlotPayloadSize);
        long cursor = 0;
        int emptyReads = 0;

        using var stopCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var closeWatch = Task.Run(async () =>
        {
            byte[] drain = ArrayPool<byte>.Shared.Rent(128);
            try
            {
                while (ws.State == WebSocketState.Open && !stopCts.IsCancellationRequested)
                {
                    var r = await ws.ReceiveAsync(drain.AsMemory(), stopCts.Token);
                    if (r.MessageType == WebSocketMessageType.Close)
                    {
                        stopCts.Cancel();
                        break;
                    }
                }
            }
            catch { stopCts.Cancel(); }
            finally { ArrayPool<byte>.Shared.Return(drain); }
        }, CancellationToken.None);

        try
        {
            while (ws.State == WebSocketState.Open && !stopCts.IsCancellationRequested)
            {
                int frames = _spmc.ReadNextBatch(ref cursor, sendBuf, batchFrames, out _);
                if (frames == 0)
                {
                    if (++emptyReads < 8)
                        Thread.SpinWait(32);
                    else
                        await Task.Delay(1, stopCts.Token);
                    continue;
                }
                emptyReads = 0;
                int bytes = frames * _spmc.SlotPayloadSize;
                await ws.SendAsync(sendBuf.AsMemory(0, bytes), WebSocketMessageType.Binary, true, stopCts.Token);
                _metrics.RecordWebSocketMessage(bytes);
            }
        }
        catch (OperationCanceledException) { }
        catch (WebSocketException) { }
        catch (IOException) { }
        catch
        {
            _metrics.RecordError();
        }
        finally
        {
            stopCts.Cancel();
            await closeWatch;
            ArrayPool<byte>.Shared.Return(sendBuf);
        }
    }
}

public sealed class WebTransportEndpointHandler
{
    private readonly ISpmcBuffer _spmc;
    private readonly IServerMetrics _metrics;

    public WebTransportEndpointHandler(ISpmcBuffer spmc, IServerMetrics metrics)
    {
        _spmc = spmc;
        _metrics = metrics;
    }

    public async Task HandleAsync(HttpContext context)
    {
        var wtFeature = context.Features.Get<IHttpWebTransportFeature>();
        if (wtFeature is null || !wtFeature.IsWebTransportRequest)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            await context.Response.WriteAsync("WebTransport over HTTP/3 request expected.");
            return;
        }

        IWebTransportSession session = await wtFeature.AcceptAsync(context.RequestAborted);
        bool streamMode = string.Equals(context.Request.Query["mode"], "stream", StringComparison.OrdinalIgnoreCase);
        var activeTasks = new ConcurrentDictionary<long, Task>();
        long taskId = 0;

        void Track(Task t)
        {
            long id = Interlocked.Increment(ref taskId);
            activeTasks[id] = t;
            _ = t.ContinueWith((_, state) => activeTasks.TryRemove((long)state!, out _), id,
                CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        }

        if (streamMode)
        {
            Track(Task.Run(() => PushUnidirectionalFirehoseAsync(session, context.RequestAborted), CancellationToken.None));
        }

        try
        {
            while (!context.RequestAborted.IsCancellationRequested)
            {
                ConnectionContext? stream = await session.AcceptStreamAsync(context.RequestAborted);
                if (stream is null) break;
                ConnectionContext accepted = stream;
                Track(Task.Run(() => HandleStreamAsync(accepted, context.RequestAborted), CancellationToken.None));
            }
        }
        catch (OperationCanceledException) { }
        catch (IOException) { }
        catch
        {
            _metrics.RecordError();
        }
        finally
        {
            if (!activeTasks.IsEmpty)
            {
                try { await Task.WhenAll(activeTasks.Values); } catch { }
            }
        }
    }

    private async Task PushUnidirectionalFirehoseAsync(IWebTransportSession session, CancellationToken ct)
    {
        ConnectionContext? uni = null;
        byte[] buf = ArrayPool<byte>.Shared.Rent(64 * _spmc.SlotPayloadSize);
        try
        {
            uni = await session.OpenUnidirectionalStreamAsync(ct);
            if (uni is null) return;
            using var streamCts = CancellationTokenSource.CreateLinkedTokenSource(ct, uni.ConnectionClosed);
            var token = streamCts.Token;
            long cursor = 0;
            int emptyReads = 0;

            while (!token.IsCancellationRequested)
            {
                int frames = _spmc.ReadNextBatch(ref cursor, buf, 64, out _);
                if (frames == 0)
                {
                    if (++emptyReads < 8)
                        Thread.SpinWait(32);
                    else
                        await Task.Delay(1, token);
                    continue;
                }
                emptyReads = 0;
                int bytes = frames * _spmc.SlotPayloadSize;
                var flush = await uni.Transport.Output.WriteAsync(buf.AsMemory(0, bytes), token);
                _metrics.RecordWebTransportMessage(bytes);
                if (flush.IsCompleted || flush.IsCanceled) break;
            }
        }
        catch (OperationCanceledException) { }
        catch (IOException) { }
        catch { _metrics.RecordError(); }
        finally
        {
            ArrayPool<byte>.Shared.Return(buf);
            if (uni is not null)
            {
                try { await uni.Transport.Output.CompleteAsync(); } catch { }
                try { await uni.DisposeAsync(); } catch { }
            }
        }
    }

    private async Task HandleStreamAsync(ConnectionContext stream, CancellationToken ct)
    {
        var input = stream.Transport.Input;
        var output = stream.Transport.Output;
        byte[] sendBuf = ArrayPool<byte>.Shared.Rent(_spmc.SlotPayloadSize);
        using var streamCts = CancellationTokenSource.CreateLinkedTokenSource(ct, stream.ConnectionClosed);
        var token = streamCts.Token;
        byte[] cmdHeap = ArrayPool<byte>.Shared.Rent(6);

        try
        {
            while (!token.IsCancellationRequested)
            {
                var readResult = await input.ReadAsync(token);
                var buffer = readResult.Buffer;
                if (buffer.Length > 0)
                {
                    bool wantsStream = false;
                    if (buffer.Length == 6)
                    {
                        buffer.CopyTo(cmdHeap);
                        wantsStream = cmdHeap.AsSpan(0, 6).SequenceEqual("STREAM"u8);
                    }
                    input.AdvanceTo(buffer.End);

                    if (wantsStream)
                    {
                        const int batchFrames = 64;
                        byte[] batchBuf = ArrayPool<byte>.Shared.Rent(batchFrames * _spmc.SlotPayloadSize);
                        try
                        {
                            long cursor = 0;
                            int emptyReads = 0;
                            while (!token.IsCancellationRequested)
                            {
                                int frames = _spmc.ReadNextBatch(ref cursor, batchBuf, batchFrames, out _);
                                if (frames == 0)
                                {
                                    if (++emptyReads < 8)
                                        Thread.SpinWait(32);
                                    else
                                        await Task.Delay(1, token);
                                    continue;
                                }
                                emptyReads = 0;
                                int bytes = frames * _spmc.SlotPayloadSize;
                                var flush = await output.WriteAsync(batchBuf.AsMemory(0, bytes), token);
                                _metrics.RecordWebTransportMessage(bytes);
                                if (flush.IsCompleted || flush.IsCanceled) break;
                            }
                        }
                        finally
                        {
                            ArrayPool<byte>.Shared.Return(batchBuf);
                        }
                        break;
                    }

                    int len = _spmc.ReadLatest(sendBuf, 0, token);
                    var res = await output.WriteAsync(sendBuf.AsMemory(0, len), token);
                    _metrics.RecordWebTransportMessage(len);
                    if (res.IsCompleted || res.IsCanceled) break;
                }
                else
                {
                    input.AdvanceTo(buffer.End);
                }

                if (readResult.IsCompleted) break;
            }
        }
        catch (OperationCanceledException) { }
        catch (IOException) { }
        catch { _metrics.RecordError(); }
        finally
        {
            ArrayPool<byte>.Shared.Return(cmdHeap);
            ArrayPool<byte>.Shared.Return(sendBuf);
            try { await output.CompleteAsync(); } catch { }
            try { await input.CompleteAsync(); } catch { }
            try { await stream.DisposeAsync(); } catch { }
        }
    }
}

public sealed class MetricsReporterService : BackgroundService
{
    private readonly ISpmcBuffer _spmc;
    private readonly IServerMetrics _metrics;

    public MetricsReporterService(ISpmcBuffer spmc, IServerMetrics metrics)
    {
        _spmc = spmc;
        _metrics = metrics;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _spmc.Start();
        long prevProd = 0, prevHttp = 0, prevWs = 0, prevWt = 0, prevBytes = 0;

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(1000, stoppingToken);
            }
            catch (OperationCanceledException) { break; }

            var spmc = _spmc.GetStats();
            var m = _metrics.Snapshot();

            Console.WriteLine(
                $"[C# KESTREL OOP] SPMC Prod: {spmc.ProducedTotal - prevProd}/s | " +
                $"HTTP: {m.HttpRequests - prevHttp}/s | WS: {m.WsMessages - prevWs}/s | " +
                $"WT: {m.WtMessages - prevWt}/s | Bandwidth: {(m.BytesSent - prevBytes) / (1024.0 * 1024.0):F2} MB/s | Err: {m.Errors}");

            prevProd = spmc.ProducedTotal;
            prevHttp = m.HttpRequests;
            prevWs = m.WsMessages;
            prevWt = m.WtMessages;
            prevBytes = m.BytesSent;
        }
    }
}

public sealed class GrpcEndpointHandler
{
    private readonly ISpmcBuffer _spmc;
    private readonly IServerMetrics _metrics;

    public GrpcEndpointHandler(ISpmcBuffer spmc, IServerMetrics metrics)
    {
        _spmc = spmc;
        _metrics = metrics;
    }

    public async Task HandleAsync(HttpContext context)
    {
        string path = context.Request.Path.Value ?? "";
        bool isUnary = path.EndsWith("/Unary", StringComparison.Ordinal);
        bool isServer = path.EndsWith("/ServerStream", StringComparison.Ordinal);
        bool isClient = path.EndsWith("/ClientStream", StringComparison.Ordinal);
        bool isBidi = path.EndsWith("/BidiStream", StringComparison.Ordinal);
        if (!isUnary && !isServer && !isClient && !isBidi)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        context.Response.StatusCode = StatusCodes.Status200OK;
        context.Response.ContentType = "application/grpc";
        context.Response.DeclareTrailer("grpc-status");

        var ct = context.RequestAborted;
        if (isUnary || isClient)
        {
            await DrainRequestAsync(context.Request.BodyReader, ct);
            await SendSingleGrpcFrameAsync(context.Response.BodyWriter, ct);
        }
        else if (isServer)
        {
            await DrainRequestAsync(context.Request.BodyReader, ct);
            await StreamGrpcFramesAsync(context.Response.BodyWriter, ct);
        }
        else
        {
            using var readCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var readTask = DrainRequestAsync(context.Request.BodyReader, readCts.Token);
            var writeTask = StreamGrpcFramesAsync(context.Response.BodyWriter, ct);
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

    private async Task DrainRequestAsync(System.IO.Pipelines.PipeReader reader, CancellationToken ct)
    {
        try
        {
            while (!ct.IsCancellationRequested)
            {
                var res = await reader.ReadAsync(ct);
                if (res.Buffer.Length > 0)
                {
                    _metrics.RecordHttpBytes((int)Math.Min(res.Buffer.Length, int.MaxValue));
                }
                reader.AdvanceTo(res.Buffer.End);
                if (res.IsCompleted || res.IsCanceled) break;
            }
        }
        catch (OperationCanceledException) { }
        catch (IOException) { }
    }

    private async Task SendSingleGrpcFrameAsync(System.IO.Pipelines.PipeWriter writer, CancellationToken ct)
    {
        int frameLen = _spmc.SlotPayloadSize;
        int grpcLen = 5 + frameLen;
        byte[] tmp = ArrayPool<byte>.Shared.Rent(frameLen);
        byte[] outBuf = ArrayPool<byte>.Shared.Rent(grpcLen);
        try
        {
            _spmc.ReadLatest(tmp, 0, ct);
            outBuf[0] = 0;
            BinaryPrimitives.WriteInt32BigEndian(outBuf.AsSpan(1, 4), frameLen);
            Buffer.BlockCopy(tmp, 0, outBuf, 5, frameLen);
            await writer.WriteAsync(outBuf.AsMemory(0, grpcLen), ct);
            _metrics.RecordHttpRequest(grpcLen);
        }
        catch (OperationCanceledException) { }
        catch (IOException) { }
        finally
        {
            ArrayPool<byte>.Shared.Return(tmp);
            ArrayPool<byte>.Shared.Return(outBuf);
        }
    }

    private async Task StreamGrpcFramesAsync(System.IO.Pipelines.PipeWriter writer, CancellationToken ct)
    {
        const int batchFrames = 64;
        int slotSize = _spmc.SlotPayloadSize;
        int grpcFrameSize = 5 + slotSize;
        byte[] rawBatch = ArrayPool<byte>.Shared.Rent(batchFrames * slotSize);
        byte[] grpcBatch = ArrayPool<byte>.Shared.Rent(batchFrames * grpcFrameSize);

        try
        {
            _metrics.RecordHttpRequest(0);
            long cursor = 0;
            int emptyReads = 0;

            while (!ct.IsCancellationRequested)
            {
                int read = _spmc.ReadNextBatch(ref cursor, rawBatch, batchFrames, out _);
                if (read == 0)
                {
                    if (++emptyReads < 8)
                        Thread.SpinWait(32);
                    else
                        await Task.Delay(1, ct);
                    continue;
                }
                emptyReads = 0;
                for (int i = 0; i < read; i++)
                {
                    int dstOff = i * grpcFrameSize;
                    grpcBatch[dstOff] = 0;
                    BinaryPrimitives.WriteInt32BigEndian(grpcBatch.AsSpan(dstOff + 1, 4), slotSize);
                    Buffer.BlockCopy(rawBatch, i * slotSize, grpcBatch, dstOff + 5, slotSize);
                }
                int bytes = read * grpcFrameSize;
                var flush = await writer.WriteAsync(grpcBatch.AsMemory(0, bytes), ct);
                _metrics.RecordHttpBytes(bytes);
                if (flush.IsCompleted || flush.IsCanceled) break;
            }
        }
        catch (OperationCanceledException) { }
        catch (IOException) { }
        finally
        {
            ArrayPool<byte>.Shared.Return(rawBatch);
            ArrayPool<byte>.Shared.Return(grpcBatch);
        }
    }
}
