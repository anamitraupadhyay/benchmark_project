using System.Buffers;
using System.Buffers.Binary;
using System.Net.WebSockets;
using System.Text.Json;

namespace CsharpHttpSysOop;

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
        catch (OperationCanceledException) { }
        catch (IOException) { }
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
        var net = _metrics.Snapshot();
        var payload = new
        {
            server = "csharp_httpsys_oop",
            spmc.PublishedSequence,
            spmc.ProducedTotal,
            spmc.ConsumedTotal,
            spmc.LappedTotal,
            net.HttpRequests,
            net.WsMessages,
            net.BytesSent,
            net.Errors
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
            await RunContinuousFirehoseAsync(ws, context.RequestAborted);
            return;
        }

        byte[] recvBuf = ArrayPool<byte>.Shared.Rent(256);
        byte[] sendBuf = ArrayPool<byte>.Shared.Rent(_spmc.SlotPayloadSize);
        try
        {
            while (ws.State == WebSocketState.Open && !context.RequestAborted.IsCancellationRequested)
            {
                int msgLen = 0;
                ValueWebSocketReceiveResult result;
                do
                {
                    int rem = 256 - msgLen;
                    var slice = rem > 0 ? recvBuf.AsMemory(msgLen, rem) : recvBuf.AsMemory(0, 256);
                    result = await ws.ReceiveAsync(slice, context.RequestAborted);
                    if (result.MessageType == WebSocketMessageType.Close)
                    {
                        if (ws.State == WebSocketState.CloseReceived || ws.State == WebSocketState.Open)
                            await ws.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "bye", CancellationToken.None);
                        return;
                    }
                    msgLen += result.Count;
                }
                while (!result.EndOfMessage && !context.RequestAborted.IsCancellationRequested);

                if (msgLen == 6 && recvBuf.AsSpan(0, 6).SequenceEqual("STREAM"u8))
                {
                    await RunContinuousFirehoseAsync(ws, context.RequestAborted);
                    break;
                }

                int len = _spmc.ReadLatest(sendBuf, 0, context.RequestAborted);
                await ws.SendAsync(sendBuf.AsMemory(0, len), WebSocketMessageType.Binary, true, context.RequestAborted);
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

    private async Task RunContinuousFirehoseAsync(WebSocket ws, CancellationToken ct)
    {
        const int batchFrames = 64;
        byte[] sendBuf = ArrayPool<byte>.Shared.Rent(batchFrames * _spmc.SlotPayloadSize);
        long cursor = 0;
        int emptyReads = 0;
        using var stopCts = CancellationTokenSource.CreateLinkedTokenSource(ct);

        Task closeWatch = Task.Run(async () =>
        {
            byte[] drain = ArrayPool<byte>.Shared.Rent(128);
            try
            {
                while (ws.State == WebSocketState.Open && !stopCts.IsCancellationRequested)
                {
                    var r = await ws.ReceiveAsync(drain.AsMemory(0, 128), stopCts.Token);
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
        string method = context.Request.RouteValues["method"] as string ?? string.Empty;
        bool isUnaryOrClient = method is "Unary" or "ClientStream";
        bool isServer = method == "ServerStream";
        bool isBidi = method == "BidiStream";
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
        catch (OperationCanceledException) { }
        catch (IOException) { }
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
        long prevProd = 0, prevHttp = 0, prevWs = 0, prevBytes = 0;
        while (!stoppingToken.IsCancellationRequested)
        {
            try { await Task.Delay(1000, stoppingToken); }
            catch (OperationCanceledException) { break; }

            var st = _spmc.GetStats();
            var m = _metrics.Snapshot();
            Console.WriteLine(
                $"[C# HTTP.SYS OOP] SPMC Prod: {st.ProducedTotal - prevProd}/s | " +
                $"HTTP: {m.HttpRequests - prevHttp}/s | WS: {m.WsMessages - prevWs}/s | " +
                $"Bandwidth: {(m.BytesSent - prevBytes) / (1024.0 * 1024.0):F2} MB/s | Err: {m.Errors}");

            prevProd = st.ProducedTotal;
            prevHttp = m.HttpRequests;
            prevWs = m.WsMessages;
            prevBytes = m.BytesSent;
        }
    }
}
