package com.example.common

import io.netty.buffer.ByteBuf
import io.netty.channel.*
import io.netty.handler.codec.http.*
import io.netty.handler.codec.http.websocketx.*
import io.netty.handler.codec.http2.*
import io.netty.handler.ssl.ApplicationProtocolNames
import io.netty.handler.ssl.ApplicationProtocolNegotiationHandler
import io.netty.handler.ssl.SslContext
import io.netty.incubator.codec.http3.*
import io.netty.incubator.codec.quic.QuicStreamChannel
import io.netty.util.AsciiString
import io.netty.util.ReferenceCountUtil
import java.util.concurrent.Executor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.LongAdder
import java.util.function.LongFunction

class ServerMetricsCounters(val name: String) {
    val httpRequests = LongAdder()
    val wsMessages = LongAdder()
    val wtMessages = LongAdder()
    val bytesSent = LongAdder()
    val errors = LongAdder()

    fun startReporter(group: EventLoopGroup, spmc: SpmcBuffer) {
        var prevProd = 0L
        var prevHttp = 0L
        var prevWs = 0L
        var prevWt = 0L
        var prevBytes = 0L
        group.scheduleAtFixedRate({
            val st = spmc.stats()
            val h = httpRequests.sum()
            val w = wsMessages.sum()
            val t = wtMessages.sum()
            val b = bytesSent.sum()
            val e = errors.sum()
            val mb = (b - prevBytes) / (1024.0 * 1024.0)
            println(
                "[$name] SPMC Prod: ${st.produced - prevProd}/s | " +
                    "HTTP: ${h - prevHttp}/s | WS: ${w - prevWs}/s | WT: ${t - prevWt}/s | " +
                    "Bandwidth: ${"%.2f".format(mb)} MB/s | Err: $e"
            )
            prevProd = st.produced
            prevHttp = h
            prevWs = w
            prevWt = t
            prevBytes = b
        }, 1, 1, TimeUnit.SECONDS)
    }

    fun toJson(protocol: String, spmc: SpmcBuffer): String {
        val st = spmc.stats()
        return """{"server":"$name","protocol":"$protocol","spmc":{"published":${st.published},"produced":${st.produced},"consumed":${st.consumed},"lapped":${st.lapped}},"metrics":{"httpRequests":${httpRequests.sum()},"wsMessages":${wsMessages.sum()},"wtMessages":${wtMessages.sum()},"bytesSent":${bytesSent.sum()},"errors":${errors.sum()}}}"""
    }
}

private val OCTET_STREAM = AsciiString.cached("application/octet-stream")
private val JSON_TYPE = AsciiString.cached("application/json")
private val GRPC_TYPE = AsciiString.cached("application/grpc")
private val GRPC_STATUS_HEADER = AsciiString.cached("grpc-status")
private val GRPC_STATUS_OK = AsciiString.cached("0")
private val STATUS_200 = AsciiString.cached("200")
private val WT_DRAFT_HEADER = AsciiString.cached("sec-webtransport-http3-draft")
private val WT_DRAFT_VALUE = AsciiString.cached("draft02")

private fun readLatestGrpcFrame(spmc: SpmcBuffer, out: ByteBuf): Int {
    val slotSize = spmc.slotPayloadSize
    out.writeByte(0)
    out.writeInt(slotSize)
    spmc.readLatestInto(out)
    return 5 + slotSize
}

private fun wrapBatchAsGrpc(raw: ByteBuf, count: Int, slotSize: Int, out: ByteBuf): Int {
    val grpcSize = 5 + slotSize
    for (i in 0 until count) {
        out.writeByte(0)
        out.writeInt(slotSize)
        out.writeBytes(raw, raw.readerIndex() + i * slotSize, slotSize)
    }
    return count * grpcSize
}

private data class StreamRequestSpec(val continuous: Boolean, val count: Int)

private fun parseStreamSpec(uri: String): StreamRequestSpec {
    val continuous = uri.contains("mode=continuous", ignoreCase = true) ||
        uri.contains("mode=stream", ignoreCase = true)
    if (continuous) return StreamRequestSpec(continuous = true, count = 0)

    val idx = uri.indexOf("count=")
    if (idx < 0) return StreamRequestSpec(continuous = false, count = 1000)
    val parsed = uri.substring(idx + 6).takeWhile { it.isDigit() }.toIntOrNull()
    return if (parsed != null && parsed <= 0) {
        StreamRequestSpec(continuous = true, count = 0)
    } else {
        StreamRequestSpec(continuous = false, count = (parsed ?: 1000).coerceIn(1, 1_000_000))
    }
}

/**
 * Single-chain bounded-tick async stream pump that eliminates EventLoop starvation,
 * supports both finite and infinite continuous streams, and avoids duplicate pump chains
 * when ctx.flush() triggers synchronous channelWritabilityChanged callbacks.
 */
private class AsyncByteStreamPump(
    private val spmc: SpmcBuffer,
    private val batchFrames: Int,
    private val maxBatchesPerTick: Int = 16,
    private val isWritableFn: (ChannelHandlerContext) -> Boolean,
    private val writeBatchFn: (ChannelHandlerContext, ByteBuf, Int, Boolean) -> ChannelFuture?,
    private val onFinishFn: (ChannelHandlerContext) -> Unit,
    private val onBytesFn: (Int, Int) -> Unit,
    private val continuous: Boolean,
    private val totalFrames: Int
) {
    private val cursor = longArrayOf(0L)
    private var sentFrames = 0
    private var pumping = false
    private var pumpScheduled = false
    private var active = true
    private var emptyReads = 0

    fun stop() {
        active = false
    }

    fun schedule(ctx: ChannelHandlerContext) {
        if (!active || pumping || pumpScheduled || !ctx.channel().isActive) return
        pumpScheduled = true
        ctx.executor().execute {
            pumpScheduled = false
            runTick(ctx)
        }
    }

    fun runTick(ctx: ChannelHandlerContext) {
        if (!active || pumping || !ctx.channel().isActive) return
        pumping = true
        var lastFuture: ChannelFuture? = null
        var finishedNow = false
        var emptyTick = false
        try {
            var batches = 0
            while (active && ctx.channel().isActive && isWritableFn(ctx) && batches < maxBatchesPerTick) {
                if (!continuous && sentFrames >= totalFrames) {
                    finishedNow = true
                    break
                }
                val toRead = if (continuous) batchFrames else minOf(batchFrames, totalFrames - sentFrames)
                val buf = ctx.alloc().directBuffer(toRead * spmc.slotPayloadSize)
                val read = try {
                    spmc.readNextBatchInto(cursor, buf, toRead)
                } catch (t: Throwable) {
                    buf.release()
                    throw t
                }
                if (read == 0) {
                    buf.release()
                    emptyTick = true
                    break
                }
                emptyReads = 0
                sentFrames += read
                val isLast = !continuous && sentFrames >= totalFrames
                val bytes = read * spmc.slotPayloadSize
                onBytesFn(read, bytes)
                lastFuture = writeBatchFn(ctx, buf, bytes, isLast)
                batches++
                if (isLast) {
                    finishedNow = true
                    break
                }
            }
            if (lastFuture != null || finishedNow) {
                ctx.flush()
            }
        } finally {
            pumping = false
        }

        if (finishedNow) {
            active = false
            onFinishFn(ctx)
            return
        }

        if (!active || !ctx.channel().isActive) return

        if (emptyTick) {
            if (++emptyReads < 8) {
                schedule(ctx)
            } else if (!pumpScheduled) {
                pumpScheduled = true
                ctx.executor().schedule({
                    pumpScheduled = false
                    runTick(ctx)
                }, 1, TimeUnit.MILLISECONDS)
            }
        } else if (isWritableFn(ctx)) {
            schedule(ctx)
        } else if (lastFuture != null) {
            lastFuture.addListener { f ->
                if (!f.isSuccess) {
                    active = false
                } else if (active && ctx.channel().isActive && isWritableFn(ctx)) {
                    schedule(ctx)
                }
            }
        }
    }
}

fun createHttp2ServerHandler(
    spmc: SpmcBuffer,
    metrics: ServerMetricsCounters,
    offload: Executor?
): ChannelHandler {
    return Http2MultiplexHandler(object : ChannelInitializer<Channel>() {
        override fun initChannel(ch: Channel) {
            ch.pipeline().addLast(Http2StreamSpmcHandler(spmc, metrics, offload))
        }
    })
}

class Http2StreamSpmcHandler(
    private val spmc: SpmcBuffer,
    private val metrics: ServerMetricsCounters,
    private val offload: Executor?
) : ChannelInboundHandlerAdapter() {
    @Volatile
    private var streamPump: AsyncByteStreamPump? = null
    private var currentPath: String = "/"
    private var headersHandled = false

    override fun channelRead(ctx: ChannelHandlerContext, msg: Any) {
        if (msg is Http2HeadersFrame) {
            msg.headers().path()?.let { currentPath = it.toString() }
            if (currentPath.startsWith("/spmc.SpmcService/BidiStream")) {
                if (!headersHandled) {
                    headersHandled = true
                    startGrpcStream(ctx, isBidi = true)
                }
                if (msg.isEndStream) {
                    streamPump?.stop()
                    val trailers = DefaultHttp2Headers().set(GRPC_STATUS_HEADER, GRPC_STATUS_OK)
                    ctx.writeAndFlush(DefaultHttp2HeadersFrame(trailers, true))
                }
                return
            }
            if (msg.isEndStream && !headersHandled) {
                headersHandled = true
                dispatch(ctx, currentPath)
            }
        } else if (msg is Http2DataFrame) {
            val end = msg.isEndStream
            msg.release()
            if (end && !headersHandled) {
                headersHandled = true
                dispatch(ctx, currentPath)
            } else if (end && currentPath.startsWith("/spmc.SpmcService/BidiStream")) {
                streamPump?.stop()
                val trailers = DefaultHttp2Headers().set(GRPC_STATUS_HEADER, GRPC_STATUS_OK)
                ctx.writeAndFlush(DefaultHttp2HeadersFrame(trailers, true))
            }
        }
    }

    private fun dispatch(ctx: ChannelHandlerContext, path: String) {
        val work = Runnable {
            try {
                when {
                    path.startsWith("/spmc.SpmcService/Unary") || path.startsWith("/spmc.SpmcService/ClientStream") ->
                        sendGrpcSingle(ctx)
                    path.startsWith("/spmc.SpmcService/ServerStream") ->
                        startGrpcStream(ctx, isBidi = false)
                    path.startsWith("/spmc/stream") -> startBurst(ctx, parseStreamSpec(path))
                    path.startsWith("/metrics") -> sendMetrics(ctx)
                    else -> sendSingle(ctx)
                }
            } catch (_: Throwable) {
                metrics.errors.increment()
                ctx.close()
            }
        }
        if (offload != null) offload.execute(work) else work.run()
    }

    private fun sendGrpcSingle(ctx: ChannelHandlerContext) {
        val grpcSize = 5 + spmc.slotPayloadSize
        val buf = ctx.alloc().buffer(grpcSize)
        try {
            readLatestGrpcFrame(spmc, buf)
        } catch (t: Throwable) {
            buf.release()
            throw t
        }
        val headers = DefaultHttp2Headers().status(STATUS_200)
            .set(HttpHeaderNames.CONTENT_TYPE, GRPC_TYPE)
        val trailers = DefaultHttp2Headers().set(GRPC_STATUS_HEADER, GRPC_STATUS_OK)
        ctx.write(DefaultHttp2HeadersFrame(headers, false))
        ctx.write(DefaultHttp2DataFrame(buf, false))
        ctx.writeAndFlush(DefaultHttp2HeadersFrame(trailers, true))
        metrics.httpRequests.increment()
        metrics.bytesSent.add(grpcSize.toLong())
    }

    private fun startGrpcStream(ctx: ChannelHandlerContext, isBidi: Boolean) {
        val headers = DefaultHttp2Headers().status(STATUS_200)
            .set(HttpHeaderNames.CONTENT_TYPE, GRPC_TYPE)
        ctx.writeAndFlush(DefaultHttp2HeadersFrame(headers, false))
        metrics.httpRequests.increment()

        val grpcFrameSize = 5 + spmc.slotPayloadSize
        val pump = AsyncByteStreamPump(
            spmc = spmc,
            batchFrames = 64,
            isWritableFn = { c -> c.channel().isWritable },
            writeBatchFn = { c, rawBuf, _, _ ->
                val count = rawBuf.readableBytes() / spmc.slotPayloadSize
                val gBuf = c.alloc().buffer(count * grpcFrameSize)
                try {
                    wrapBatchAsGrpc(rawBuf, count, spmc.slotPayloadSize, gBuf)
                } catch (t: Throwable) {
                    gBuf.release()
                    throw t
                } finally {
                    rawBuf.release()
                }
                c.write(DefaultHttp2DataFrame(gBuf, false))
            },
            onFinishFn = { c ->
                val trailers = DefaultHttp2Headers().set(GRPC_STATUS_HEADER, GRPC_STATUS_OK)
                c.writeAndFlush(DefaultHttp2HeadersFrame(trailers, true))
            },
            onBytesFn = { frames, _ -> metrics.bytesSent.add(frames.toLong() * grpcFrameSize) },
            continuous = true,
            totalFrames = 0
        )
        streamPump = pump
        if (!ctx.channel().isActive) {
            pump.stop()
            return
        }
        pump.schedule(ctx)
        if (isBidi) {
            // Bidi continues until client closes or stream resets
        }
    }

    private fun sendSingle(ctx: ChannelHandlerContext) {
        val buf = ctx.alloc().buffer(spmc.slotPayloadSize)
        val len = try {
            spmc.readLatestInto(buf)
        } catch (t: Throwable) {
            buf.release()
            throw t
        }
        val headers = DefaultHttp2Headers().status(STATUS_200)
            .set(HttpHeaderNames.CONTENT_TYPE, OCTET_STREAM)
            .setInt(HttpHeaderNames.CONTENT_LENGTH, len)
        ctx.write(DefaultHttp2HeadersFrame(headers, false))
        ctx.writeAndFlush(DefaultHttp2DataFrame(buf, true))
        metrics.httpRequests.increment()
        metrics.bytesSent.add(len.toLong())
    }

    private fun startBurst(ctx: ChannelHandlerContext, spec: StreamRequestSpec) {
        val headers = DefaultHttp2Headers().status(STATUS_200)
            .set(HttpHeaderNames.CONTENT_TYPE, OCTET_STREAM)
        if (!spec.continuous) {
            headers.setLong(HttpHeaderNames.CONTENT_LENGTH, spec.count.toLong() * spmc.slotPayloadSize)
        }
        ctx.writeAndFlush(DefaultHttp2HeadersFrame(headers, false))
        metrics.httpRequests.increment()

        val pump = AsyncByteStreamPump(
            spmc = spmc,
            batchFrames = 256,
            isWritableFn = { c -> c.channel().isWritable },
            writeBatchFn = { c, buf, _, isLast -> c.write(DefaultHttp2DataFrame(buf, isLast)) },
            onFinishFn = { },
            onBytesFn = { _, bytes -> metrics.bytesSent.add(bytes.toLong()) },
            continuous = spec.continuous,
            totalFrames = spec.count
        )
        streamPump = pump
        pump.schedule(ctx)
    }

    private fun sendMetrics(ctx: ChannelHandlerContext) {
        val json = metrics.toJson("HTTP/2", spmc).toByteArray(Charsets.UTF_8)
        val buf = ctx.alloc().buffer(json.size).writeBytes(json)
        val headers = DefaultHttp2Headers().status(STATUS_200)
            .set(HttpHeaderNames.CONTENT_TYPE, JSON_TYPE)
            .setInt(HttpHeaderNames.CONTENT_LENGTH, json.size)
        ctx.write(DefaultHttp2HeadersFrame(headers, false))
        ctx.writeAndFlush(DefaultHttp2DataFrame(buf, true))
    }

    override fun channelWritabilityChanged(ctx: ChannelHandlerContext) {
        if (ctx.channel().isWritable) {
            streamPump?.schedule(ctx)
        }
        super.channelWritabilityChanged(ctx)
    }

    override fun channelInactive(ctx: ChannelHandlerContext) {
        streamPump?.stop()
        super.channelInactive(ctx)
    }

    override fun exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable) {
        streamPump?.stop()
        ctx.close()
    }
}

class Http1AndWebSocketHandler(
    private val spmc: SpmcBuffer,
    private val metrics: ServerMetricsCounters,
    private val offload: Executor?,
    private val isTls: Boolean
) : SimpleChannelInboundHandler<Any>() {
    private var handshaker: WebSocketServerHandshaker? = null
    private var activePump: AsyncByteStreamPump? = null
    private var closeAfterStream = false

    override fun channelRead0(ctx: ChannelHandlerContext, msg: Any) {
        when (msg) {
            is FullHttpRequest -> handleHttpRequest(ctx, msg)
            is WebSocketFrame -> handleWsFrame(ctx, msg)
        }
    }

    private fun handleHttpRequest(ctx: ChannelHandlerContext, req: FullHttpRequest) {
        val uri = req.uri()
        if (uri.startsWith("/ws") && req.headers().containsValue(HttpHeaderNames.UPGRADE, HttpHeaderValues.WEBSOCKET, true)) {
            val scheme = if (isTls) "wss" else "ws"
            val wsUrl = "$scheme://${req.headers().get(HttpHeaderNames.HOST) ?: "localhost"}$uri"
            val factory = WebSocketServerHandshakerFactory(wsUrl, null, true, 65536)
            val hs = factory.newHandshaker(req)
            if (hs == null) {
                WebSocketServerHandshakerFactory.sendUnsupportedVersionResponse(ctx.channel())
                return
            }
            handshaker = hs
            val streamMode = uri.contains("mode=stream", ignoreCase = true)
            hs.handshake(ctx.channel(), req).addListener { f ->
                if (f.isSuccess && streamMode) {
                    startWsStreamLoop(ctx)
                }
            }
            return
        }

        val keepAlive = HttpUtil.isKeepAlive(req)
        val work = Runnable {
            try {
                when {
                    uri.startsWith("/spmc/stream") -> startHttp1Burst(ctx, parseStreamSpec(uri), keepAlive)
                    uri.startsWith("/metrics") -> {
                        val json = metrics.toJson("HTTP/1.1", spmc).toByteArray(Charsets.UTF_8)
                        val buf = ctx.alloc().buffer(json.size).writeBytes(json)
                        val resp = DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK, buf)
                        resp.headers().set(HttpHeaderNames.CONTENT_TYPE, JSON_TYPE)
                        resp.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, json.size)
                        writeHttp1AndFinish(ctx, resp, keepAlive)
                    }
                    else -> {
                        val buf = ctx.alloc().buffer(spmc.slotPayloadSize)
                        val len = try {
                            spmc.readLatestInto(buf)
                        } catch (t: Throwable) {
                            buf.release()
                            throw t
                        }
                        val resp = DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK, buf)
                        resp.headers().set(HttpHeaderNames.CONTENT_TYPE, OCTET_STREAM)
                        resp.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, len)
                        writeHttp1AndFinish(ctx, resp, keepAlive)
                        metrics.httpRequests.increment()
                        metrics.bytesSent.add(len.toLong())
                    }
                }
            } catch (_: Throwable) {
                metrics.errors.increment()
                ctx.close()
            }
        }
        if (offload != null) offload.execute(work) else work.run()
    }

    private fun writeHttp1AndFinish(ctx: ChannelHandlerContext, resp: FullHttpResponse, keepAlive: Boolean) {
        if (keepAlive) {
            resp.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE)
            ctx.writeAndFlush(resp)
        } else {
            ctx.writeAndFlush(resp).addListener(ChannelFutureListener.CLOSE)
        }
    }

    private fun startHttp1Burst(ctx: ChannelHandlerContext, spec: StreamRequestSpec, keepAlive: Boolean) {
        val resp = DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK)
        resp.headers().set(HttpHeaderNames.CONTENT_TYPE, OCTET_STREAM)
        if (spec.continuous) {
            resp.headers().set(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED)
        } else {
            resp.headers().set(HttpHeaderNames.CONTENT_LENGTH, spec.count.toLong() * spmc.slotPayloadSize)
        }
        if (keepAlive) resp.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE)
        ctx.writeAndFlush(resp)
        metrics.httpRequests.increment()
        closeAfterStream = !keepAlive

        activePump?.stop()
        val pump = AsyncByteStreamPump(
            spmc = spmc,
            batchFrames = 256,
            isWritableFn = { c -> c.channel().isWritable },
            writeBatchFn = { c, buf, _, _ -> c.write(DefaultHttpContent(buf)) },
            onFinishFn = { c ->
                val fut = c.writeAndFlush(LastHttpContent.EMPTY_LAST_CONTENT)
                if (closeAfterStream) fut.addListener(ChannelFutureListener.CLOSE)
            },
            onBytesFn = { _, bytes -> metrics.bytesSent.add(bytes.toLong()) },
            continuous = spec.continuous,
            totalFrames = spec.count
        )
        activePump = pump
        pump.schedule(ctx)
    }

    private fun handleWsFrame(ctx: ChannelHandlerContext, frame: WebSocketFrame) {
        when (frame) {
            is CloseWebSocketFrame -> {
                activePump?.stop()
                handshaker?.close(ctx.channel(), frame.retain()) ?: ctx.close()
            }
            is PingWebSocketFrame -> ctx.writeAndFlush(PongWebSocketFrame(frame.content().retain()))
            is PongWebSocketFrame -> Unit
            else -> {
                val data = frame.content()
                val isStreamCmd = data.readableBytes() == 6 &&
                    data.toString(Charsets.US_ASCII) == "STREAM"
                if (isStreamCmd) {
                    startWsStreamLoop(ctx)
                    return
                }
                val work = Runnable {
                    val buf = ctx.alloc().buffer(spmc.slotPayloadSize)
                    try {
                        val len = spmc.readLatestInto(buf)
                        ctx.writeAndFlush(BinaryWebSocketFrame(buf))
                        metrics.wsMessages.increment()
                        metrics.bytesSent.add(len.toLong())
                    } catch (_: Throwable) {
                        buf.release()
                        metrics.errors.increment()
                    }
                }
                if (offload != null) offload.execute(work) else work.run()
            }
        }
    }

    private fun startWsStreamLoop(ctx: ChannelHandlerContext) {
        if (activePump != null) return
        val pump = AsyncByteStreamPump(
            spmc = spmc,
            batchFrames = 64,
            isWritableFn = { c -> c.channel().isWritable },
            writeBatchFn = { c, buf, _, _ -> c.write(BinaryWebSocketFrame(buf)) },
            onFinishFn = { },
            onBytesFn = { frames, bytes ->
                metrics.wsMessages.add(frames.toLong())
                metrics.bytesSent.add(bytes.toLong())
            },
            continuous = true,
            totalFrames = 0
        )
        activePump = pump
        pump.schedule(ctx)
    }

    override fun channelWritabilityChanged(ctx: ChannelHandlerContext) {
        if (ctx.channel().isWritable) {
            activePump?.schedule(ctx)
        }
        super.channelWritabilityChanged(ctx)
    }

    override fun channelInactive(ctx: ChannelHandlerContext) {
        activePump?.stop()
        super.channelInactive(ctx)
    }

    override fun exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable) {
        activePump?.stop()
        ctx.close()
    }
}

class AlpnTlsInitializer(
    private val sslCtx: SslContext,
    private val spmc: SpmcBuffer,
    private val metrics: ServerMetricsCounters,
    private val offload: Executor?
) : ChannelInitializer<Channel>() {
    override fun initChannel(ch: Channel) {
        ch.pipeline().addLast(sslCtx.newHandler(ch.alloc()))
        ch.pipeline().addLast(object : ApplicationProtocolNegotiationHandler(ApplicationProtocolNames.HTTP_1_1) {
            override fun configurePipeline(ctx: ChannelHandlerContext, protocol: String) {
                if (ApplicationProtocolNames.HTTP_2 == protocol) {
                    val h2Codec = Http2FrameCodecBuilder.forServer()
                        .initialSettings(
                            Http2Settings()
                                .maxConcurrentStreams(1000)
                                .initialWindowSize(4 * 1024 * 1024)
                        )
                        .build()
                    ctx.pipeline().addLast(h2Codec, createHttp2ServerHandler(spmc, metrics, offload))
                } else {
                    ctx.pipeline().addLast(
                        HttpServerCodec(),
                        HttpObjectAggregator(65536),
                        Http1AndWebSocketHandler(spmc, metrics, offload, isTls = true)
                    )
                }
            }
        })
    }
}

fun createHttp3QuicChannelInitializer(
    spmc: SpmcBuffer,
    metrics: ServerMetricsCounters,
    offload: Executor?
): ChannelHandler {
    return object : ChannelInitializer<Channel>() {
        override fun initChannel(ch: Channel) {
            val settings = DefaultHttp3SettingsFrame().apply {
                put(0x08L, 1L)
                put(0x33L, 1L)
                put(0xffd277L, 1L)
                put(0x2b603742L, 1L)
            }

            val reqHandler = Http3SpmcRequestHandler(spmc, metrics, offload)
            val unknownUniFactory = LongFunction<ChannelHandler> { streamType ->
                if (streamType == 0x54L) {
                    WebTransportUniStreamHandler(metrics)
                } else {
                    ChannelInboundHandlerAdapter()
                }
            }

            val h3Handler = Http3ServerConnectionHandler(
                reqHandler,
                null,
                unknownUniFactory,
                settings,
                true
            )

            ch.pipeline().addLast(h3Handler)
            ch.pipeline().addLast(object : ChannelInboundHandlerAdapter() {
                override fun channelRead(ctx: ChannelHandlerContext, msg: Any) {
                    if (msg is QuicStreamChannel && msg.type() == io.netty.incubator.codec.quic.QuicStreamType.BIDIRECTIONAL) {
                        msg.pipeline().addFirst("wtBidiSniffer", WebTransportBidiSniffer(spmc, metrics, offload))
                    }
                    ctx.fireChannelRead(msg)
                }
            })
        }
    }
}

@ChannelHandler.Sharable
class Http3SpmcRequestHandler(
    private val spmc: SpmcBuffer,
    private val metrics: ServerMetricsCounters,
    private val offload: Executor?
) : Http3RequestStreamInboundHandler() {

    override fun channelRead(ctx: ChannelHandlerContext, frame: Http3HeadersFrame) {
        val headers = frame.headers()
        val method = headers.method()?.toString() ?: "GET"
        val protocol = headers.get(AsciiString.cached(":protocol"))?.toString()
        val path = headers.path()?.toString() ?: "/"

        if (method.equals("CONNECT", ignoreCase = true) && "webtransport".equals(protocol, ignoreCase = true)) {
            ctx.channel().attr(WT_ATTR).set(true)
            val respHeaders = DefaultHttp3Headers().status(STATUS_200)
                .set(WT_DRAFT_HEADER, WT_DRAFT_VALUE)
            ctx.writeAndFlush(DefaultHttp3HeadersFrame(respHeaders))
            return
        }

        ctx.channel().attr(PATH_ATTR).set(path)
    }

    override fun channelRead(ctx: ChannelHandlerContext, frame: Http3DataFrame) {
        frame.release()
    }

    override fun channelInputClosed(ctx: ChannelHandlerContext) {
        if (ctx.channel().attr(WT_ATTR).get() == true) {
            return
        }
        val path = ctx.channel().attr(PATH_ATTR).get() ?: "/"
        dispatchHttp3Response(ctx, path)
    }

    private fun dispatchHttp3Response(ctx: ChannelHandlerContext, path: String) {
        val work = Runnable {
            try {
                when {
                    path.startsWith("/spmc/stream") -> startHttp3Burst(ctx, parseStreamSpec(path))
                    path.startsWith("/metrics") -> sendHttp3Metrics(ctx)
                    else -> sendHttp3Single(ctx)
                }
            } catch (_: Throwable) {
                metrics.errors.increment()
                ctx.close()
            }
        }
        if (offload != null) offload.execute(work) else work.run()
    }

    private fun sendHttp3Single(ctx: ChannelHandlerContext) {
        val buf = ctx.alloc().buffer(spmc.slotPayloadSize)
        val len = try {
            spmc.readLatestInto(buf)
        } catch (t: Throwable) {
            buf.release()
            throw t
        }
        val respHeaders = DefaultHttp3Headers().status(STATUS_200)
            .set(HttpHeaderNames.CONTENT_TYPE, OCTET_STREAM)
            .setInt(HttpHeaderNames.CONTENT_LENGTH, len)
        ctx.write(DefaultHttp3HeadersFrame(respHeaders))
        ctx.writeAndFlush(DefaultHttp3DataFrame(buf))
            .addListener(QuicStreamChannel.SHUTDOWN_OUTPUT)
        metrics.httpRequests.increment()
        metrics.bytesSent.add(len.toLong())
    }

    private fun startHttp3Burst(ctx: ChannelHandlerContext, spec: StreamRequestSpec) {
        val respHeaders = DefaultHttp3Headers().status(STATUS_200)
            .set(HttpHeaderNames.CONTENT_TYPE, OCTET_STREAM)
        if (!spec.continuous) {
            respHeaders.setLong(HttpHeaderNames.CONTENT_LENGTH, spec.count.toLong() * spmc.slotPayloadSize)
        }
        ctx.writeAndFlush(DefaultHttp3HeadersFrame(respHeaders))
        metrics.httpRequests.increment()

        val pump = AsyncByteStreamPump(
            spmc = spmc,
            batchFrames = 256,
            isWritableFn = { c -> c.channel().isWritable },
            writeBatchFn = { c, buf, _, _ -> c.write(DefaultHttp3DataFrame(buf)) },
            onFinishFn = { c ->
                (c.channel() as? QuicStreamChannel)?.shutdownOutput()
            },
            onBytesFn = { _, bytes -> metrics.bytesSent.add(bytes.toLong()) },
            continuous = spec.continuous,
            totalFrames = spec.count
        )
        ctx.channel().attr(H3_PUMP_ATTR).set(pump)
        pump.schedule(ctx)
    }

    override fun channelWritabilityChanged(ctx: ChannelHandlerContext) {
        if (ctx.channel().isWritable) {
            ctx.channel().attr(H3_PUMP_ATTR).get()?.schedule(ctx)
        }
        super.channelWritabilityChanged(ctx)
    }

    override fun channelInactive(ctx: ChannelHandlerContext) {
        ctx.channel().attr(H3_PUMP_ATTR).get()?.stop()
        super.channelInactive(ctx)
    }

    private fun sendHttp3Metrics(ctx: ChannelHandlerContext) {
        val json = metrics.toJson("HTTP/3", spmc).toByteArray(Charsets.UTF_8)
        val buf = ctx.alloc().buffer(json.size).writeBytes(json)
        val respHeaders = DefaultHttp3Headers().status(STATUS_200)
            .set(HttpHeaderNames.CONTENT_TYPE, JSON_TYPE)
            .setInt(HttpHeaderNames.CONTENT_LENGTH, json.size)
        ctx.write(DefaultHttp3HeadersFrame(respHeaders))
        ctx.writeAndFlush(DefaultHttp3DataFrame(buf))
            .addListener(QuicStreamChannel.SHUTDOWN_OUTPUT)
    }

    companion object {
        private val PATH_ATTR = io.netty.util.AttributeKey.valueOf<String>("h3Path")
        private val WT_ATTR = io.netty.util.AttributeKey.valueOf<Boolean>("h3Wt")
        private val H3_PUMP_ATTR = io.netty.util.AttributeKey.valueOf<AsyncByteStreamPump>("h3Pump")
    }
}

/**
 * Peeks the first QUIC varint on a bidirectional stream:
 * - 0x41 => WebTransport bidirectional stream (+ sessionId varint)
 * - 0x01 with Extended CONNECT :protocol=webtransport => WebTransport session
 * - anything else => removes itself and forwards untouched bytes to Http3FrameCodec.
 */
class WebTransportBidiSniffer(
    private val spmc: SpmcBuffer,
    private val metrics: ServerMetricsCounters,
    private val offload: Executor?
) : ChannelInboundHandlerAdapter() {
    private var acc: ByteBuf? = null

    override fun channelRead(ctx: ChannelHandlerContext, msg: Any) {
        if (msg !is ByteBuf) {
            ctx.fireChannelRead(msg)
            return
        }

        val buf: ByteBuf = if (acc == null) {
            msg
        } else {
            val target = acc!!
            try {
                if (target.readableBytes() + msg.readableBytes() > 65536) {
                    acc = null
                    target.release()
                    ctx.pipeline().remove(this)
                    ctx.fireChannelRead(msg)
                    return
                }
                target.writeBytes(msg)
            } finally {
                msg.release()
            }
            target
        }

        val rIdx = buf.readerIndex()
        val typeLen = peekVarIntLength(buf, rIdx)
        if (typeLen == 0 || buf.readableBytes() < typeLen) {
            keepAccumulating(ctx, buf)
            return
        }

        val streamType = readVarIntAt(buf, rIdx, typeLen)
        if (streamType == 0x41L) {
            val sessOff = rIdx + typeLen
            val sessLen = peekVarIntLength(buf, sessOff)
            if (sessLen == 0 || buf.readableBytes() < typeLen + sessLen) {
                keepAccumulating(ctx, buf)
                return
            }
            buf.skipBytes(typeLen + sessLen)
            acc = null

            stripHttp3Pipeline(ctx)
            ctx.pipeline().addLast("wtStream", WebTransportRawStreamHandler(spmc, metrics, offload))
            ctx.pipeline().remove(this)
            if (buf.isReadable) {
                ctx.pipeline().fireChannelRead(buf)
            } else {
                buf.release()
            }
        } else if (streamType == 0x01L) {
            val lenOff = rIdx + typeLen
            val lenBytes = peekVarIntLength(buf, lenOff)
            if (lenBytes == 0 || buf.readableBytes() < typeLen + lenBytes) {
                keepAccumulating(ctx, buf)
                return
            }
            val frameLenLong = readVarIntAt(buf, lenOff, lenBytes)
            if (frameLenLong < 0L || frameLenLong > 65536L) {
                acc = null
                ctx.pipeline().remove(this)
                ctx.fireChannelRead(buf)
                return
            }
            val frameLen = frameLenLong.toInt()
            val totalNeeded = typeLen + lenBytes + frameLen
            if (buf.readableBytes() < totalNeeded) {
                keepAccumulating(ctx, buf)
                return
            }

            val payloadStart = rIdx + typeLen + lenBytes
            if (containsAscii(buf, payloadStart, frameLen, ":protocol") &&
                containsAscii(buf, payloadStart, frameLen, "webtransport")
            ) {
                buf.release()
                acc = null
                stripHttp3Pipeline(ctx)
                ctx.pipeline().addLast("wtConnectSession", WebTransportConnectSessionHandler())
                ctx.pipeline().remove(this)
                ctx.writeAndFlush(buildWebTransportConnect200Frame(ctx))
            } else {
                acc = null
                ctx.pipeline().remove(this)
                ctx.fireChannelRead(buf)
            }
        } else {
            acc = null
            ctx.pipeline().remove(this)
            ctx.fireChannelRead(buf)
        }
    }

    private fun stripHttp3Pipeline(ctx: ChannelHandlerContext) {
        val p = ctx.pipeline()
        val toRemove = mutableListOf<String>()
        for (name in p.names()) {
            if (name != "wtBidiSniffer") toRemove.add(name)
        }
        for (name in toRemove) {
            if (p.get(name) != null) p.remove(name)
        }
    }

    private fun containsAscii(buf: ByteBuf, start: Int, len: Int, needle: String): Boolean {
        if (len < needle.length) return false
        val end = start + len - needle.length
        for (i in start..end) {
            var match = true
            for (j in needle.indices) {
                if (buf.getByte(i + j).toInt().toChar() != needle[j]) {
                    match = false
                    break
                }
            }
            if (match) return true
        }
        return false
    }

    private fun buildWebTransportConnect200Frame(ctx: ChannelHandlerContext): ByteBuf {
        val name = "sec-webtransport-http3-draft".toByteArray(Charsets.US_ASCII)
        val value = "draft02".toByteArray(Charsets.US_ASCII)
        val qpackLen = 2 + 1 + (2 + name.size + 1 + value.size)
        val out = ctx.alloc().buffer(2 + qpackLen)
        out.writeByte(0x01)
        out.writeByte(qpackLen)
        out.writeByte(0x00)
        out.writeByte(0x00)
        out.writeByte(0xd9)
        out.writeByte(0x27)
        out.writeByte(name.size - 7)
        out.writeBytes(name)
        out.writeByte(value.size)
        out.writeBytes(value)
        return out
    }

    private fun keepAccumulating(ctx: ChannelHandlerContext, buf: ByteBuf) {
        if (acc == null) {
            val copy = ctx.alloc().buffer(maxOf(64, buf.readableBytes()))
            try {
                copy.writeBytes(buf)
                acc = copy
            } catch (t: Throwable) {
                copy.release()
                throw t
            } finally {
                buf.release()
            }
        }
    }

    override fun handlerRemoved(ctx: ChannelHandlerContext) {
        acc?.release()
        acc = null
    }

    private fun peekVarIntLength(buf: ByteBuf, index: Int): Int {
        if (buf.writerIndex() <= index) return 0
        val b = buf.getUnsignedByte(index).toInt()
        return 1 shl (b ushr 6)
    }

    private fun readVarIntAt(buf: ByteBuf, index: Int, len: Int): Long {
        var v = (buf.getUnsignedByte(index).toInt() and 0x3f).toLong()
        for (i in 1 until len) {
            v = (v shl 8) or buf.getUnsignedByte(index + i).toLong()
        }
        return v
    }
}

class WebTransportConnectSessionHandler : ChannelInboundHandlerAdapter() {
    override fun channelRead(ctx: ChannelHandlerContext, msg: Any) {
        ReferenceCountUtil.release(msg)
    }

    override fun exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable) {
        ctx.close()
    }
}

class WebTransportRawStreamHandler(
    private val spmc: SpmcBuffer,
    private val metrics: ServerMetricsCounters,
    private val offload: Executor?
) : ChannelInboundHandlerAdapter() {
    private var streamPump: AsyncByteStreamPump? = null

    override fun channelRead(ctx: ChannelHandlerContext, msg: Any) {
        if (msg !is ByteBuf) {
            ctx.fireChannelRead(msg)
            return
        }
        val isStreamCmd = msg.readableBytes() == 6 && msg.toString(Charsets.US_ASCII) == "STREAM"
        msg.release()

        if (isStreamCmd) {
            if (streamPump == null) {
                val pump = AsyncByteStreamPump(
                    spmc = spmc,
                    batchFrames = 64,
                    isWritableFn = { c -> c.channel().isWritable },
                    writeBatchFn = { c, out, _, _ -> c.write(out) },
                    onFinishFn = { },
                    onBytesFn = { frames, bytes ->
                        metrics.wtMessages.add(frames.toLong())
                        metrics.bytesSent.add(bytes.toLong())
                    },
                    continuous = true,
                    totalFrames = 0
                )
                streamPump = pump
                pump.schedule(ctx)
            }
            return
        }

        val work = Runnable {
            val out = ctx.alloc().buffer(spmc.slotPayloadSize)
            try {
                val len = spmc.readLatestInto(out)
                ctx.writeAndFlush(out)
                metrics.wtMessages.increment()
                metrics.bytesSent.add(len.toLong())
            } catch (_: Throwable) {
                out.release()
                metrics.errors.increment()
                ctx.close()
            }
        }
        if (offload != null) offload.execute(work) else work.run()
    }

    override fun channelWritabilityChanged(ctx: ChannelHandlerContext) {
        if (ctx.channel().isWritable) {
            streamPump?.schedule(ctx)
        }
        super.channelWritabilityChanged(ctx)
    }

    override fun channelInactive(ctx: ChannelHandlerContext) {
        streamPump?.stop()
        super.channelInactive(ctx)
    }

    override fun exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable) {
        streamPump?.stop()
        ctx.close()
    }
}

class WebTransportUniStreamHandler(
    private val metrics: ServerMetricsCounters
) : ChannelInboundHandlerAdapter() {
    override fun channelRead(ctx: ChannelHandlerContext, msg: Any) {
        if (msg is ByteBuf) {
            msg.release()
            metrics.wtMessages.increment()
        } else {
            ctx.fireChannelRead(msg)
        }
    }
}

/**
 * Zero-aggregator HTTP/1.1 + dynamic WebSocket-upgrade handler for KotlinPerformantServer.
 */
class FastHttp1OrWsHandler(
    private val spmc: SpmcBuffer,
    private val metrics: ServerMetricsCounters,
    private val isTls: Boolean
) : ChannelInboundHandlerAdapter() {
    private var currentUri = "/"
    private var keepAlive = true
    private var pendingWrite = false
    private var activePump: AsyncByteStreamPump? = null
    private var closeAfterStream = false

    override fun channelRead(ctx: ChannelHandlerContext, msg: Any) {
        when (msg) {
            is HttpRequest -> {
                val uri = msg.uri()
                if (uri.startsWith("/ws") &&
                    msg.headers().containsValue(HttpHeaderNames.UPGRADE, HttpHeaderValues.WEBSOCKET, true)
                ) {
                    if (pendingWrite) {
                        pendingWrite = false
                        ctx.flush()
                    }
                    activePump?.stop()
                    activePump = null
                    val p = ctx.pipeline()
                    val wsAgg = HttpObjectAggregator(65536)
                    p.addBefore(ctx.name(), "wsAgg", wsAgg)
                    p.replace(this, "wsHandler", Http1AndWebSocketHandler(spmc, metrics, offload = null, isTls = isTls))
                    val codecCtx = p.context(HttpServerCodec::class.java)
                    if (codecCtx != null) {
                        codecCtx.fireChannelRead(msg)
                    } else {
                        p.firstContext().fireChannelRead(msg)
                    }
                    return
                }
                currentUri = uri
                keepAlive = HttpUtil.isKeepAlive(msg)
                if (msg is FullHttpRequest) {
                    msg.release()
                    dispatch(ctx)
                }
            }
            is LastHttpContent -> {
                msg.release()
                dispatch(ctx)
            }
            is HttpContent -> msg.release()
            else -> ReferenceCountUtil.release(msg)
        }
    }

    private fun dispatch(ctx: ChannelHandlerContext) {
        when {
            currentUri.startsWith("/spmc/stream") -> startBurst(ctx, parseStreamSpec(currentUri))
            currentUri.startsWith("/metrics") -> sendMetrics(ctx)
            else -> sendSingle(ctx)
        }
    }

    private fun sendSingle(ctx: ChannelHandlerContext) {
        val buf = ctx.alloc().directBuffer(spmc.slotPayloadSize)
        val len = try {
            spmc.readLatestInto(buf)
        } catch (t: Throwable) {
            buf.release()
            throw t
        }
        val resp = DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK, buf)
        resp.headers().set(HttpHeaderNames.CONTENT_TYPE, OCTET_STREAM)
        resp.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, len)
        if (keepAlive) {
            resp.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE)
            ctx.write(resp, ctx.voidPromise())
            pendingWrite = true
        } else {
            ctx.writeAndFlush(resp).addListener(ChannelFutureListener.CLOSE)
        }
        metrics.httpRequests.increment()
        metrics.bytesSent.add(len.toLong())
    }

    private fun startBurst(ctx: ChannelHandlerContext, spec: StreamRequestSpec) {
        if (pendingWrite) {
            pendingWrite = false
            ctx.flush()
        }
        val resp = DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK)
        resp.headers().set(HttpHeaderNames.CONTENT_TYPE, OCTET_STREAM)
        if (spec.continuous) {
            resp.headers().set(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED)
        } else {
            resp.headers().set(HttpHeaderNames.CONTENT_LENGTH, spec.count.toLong() * spmc.slotPayloadSize)
        }
        if (keepAlive) resp.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE)
        ctx.writeAndFlush(resp)
        metrics.httpRequests.increment()
        closeAfterStream = !keepAlive

        activePump?.stop()
        val pump = AsyncByteStreamPump(
            spmc = spmc,
            batchFrames = 256,
            isWritableFn = { c -> c.channel().isWritable },
            writeBatchFn = { c, buf, _, _ -> c.write(DefaultHttpContent(buf)) },
            onFinishFn = { c ->
                val fut = c.writeAndFlush(LastHttpContent.EMPTY_LAST_CONTENT)
                if (closeAfterStream) fut.addListener(ChannelFutureListener.CLOSE)
            },
            onBytesFn = { _, bytes -> metrics.bytesSent.add(bytes.toLong()) },
            continuous = spec.continuous,
            totalFrames = spec.count
        )
        activePump = pump
        pump.schedule(ctx)
    }

    private fun sendMetrics(ctx: ChannelHandlerContext) {
        val json = metrics.toJson("HTTP/1.1", spmc).toByteArray(Charsets.UTF_8)
        val buf = ctx.alloc().directBuffer(json.size).writeBytes(json)
        val resp = DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK, buf)
        resp.headers().set(HttpHeaderNames.CONTENT_TYPE, JSON_TYPE)
        resp.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, json.size)
        if (keepAlive) {
            resp.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE)
            ctx.write(resp, ctx.voidPromise())
            pendingWrite = true
        } else {
            ctx.writeAndFlush(resp).addListener(ChannelFutureListener.CLOSE)
        }
    }

    override fun channelReadComplete(ctx: ChannelHandlerContext) {
        if (pendingWrite) {
            pendingWrite = false
            ctx.flush()
        }
    }

    override fun channelWritabilityChanged(ctx: ChannelHandlerContext) {
        if (ctx.channel().isWritable) {
            activePump?.schedule(ctx)
        }
        super.channelWritabilityChanged(ctx)
    }

    override fun channelInactive(ctx: ChannelHandlerContext) {
        activePump?.stop()
        super.channelInactive(ctx)
    }

    override fun exceptionCaught(ctx: ChannelHandlerContext, cause: Throwable) {
        activePump?.stop()
        ctx.close()
    }
}

/**
 * Low-level HTTP/2 connection handler that avoids per-stream Http2StreamChannel/ChannelPipeline allocation
 * and uses Http2RemoteFlowController writability + bounded-tick AsyncByteStreamPump for burst/continuous streams.
 */
fun createFastHttp2ConnectionHandler(
    spmc: SpmcBuffer,
    metrics: ServerMetricsCounters
): Http2ConnectionHandler {
    val connection = DefaultHttp2Connection(true)
    val frameWriter = DefaultHttp2FrameWriter()
    val encoder = DefaultHttp2ConnectionEncoder(connection, frameWriter)
    val decoder = DefaultHttp2ConnectionDecoder(connection, encoder, DefaultHttp2FrameReader())
    val settings = Http2Settings()
        .maxConcurrentStreams(2048)
        .initialWindowSize(4 * 1024 * 1024)

    val pathKey = connection.newKey()
    val pumpKey = connection.newKey()
    val activeStreams = HashMap<Int, Pair<ChannelHandlerContext, AsyncByteStreamPump>>(64)

    connection.addListener(object : Http2ConnectionAdapter() {
        override fun onStreamRemoved(stream: Http2Stream) {
            activeStreams.remove(stream.id())?.second?.stop()
        }
    })

    encoder.flowController().listener { stream ->
        val entry = activeStreams[stream.id()] ?: return@listener
        if (encoder.flowController().isWritable(stream) && entry.first.channel().isWritable) {
            entry.second.schedule(entry.first)
        }
    }

    return object : Http2ConnectionHandler(decoder, encoder, settings) {
        init {
            decoder.frameListener(object : Http2FrameAdapter() {
                override fun onHeadersRead(
                    ctx: ChannelHandlerContext,
                    streamId: Int,
                    headers: Http2Headers,
                    streamDependency: Int,
                    weight: Short,
                    exclusive: Boolean,
                    padding: Int,
                    endOfStream: Boolean
                ) = handleHeaders(ctx, streamId, headers, endOfStream)

                override fun onHeadersRead(
                    ctx: ChannelHandlerContext,
                    streamId: Int,
                    headers: Http2Headers,
                    padding: Int,
                    endOfStream: Boolean
                ) = handleHeaders(ctx, streamId, headers, endOfStream)

                private fun handleHeaders(
                    ctx: ChannelHandlerContext,
                    streamId: Int,
                    headers: Http2Headers,
                    endOfStream: Boolean
                ) {
                    val stream = connection.stream(streamId) ?: return
                    if (stream.getProperty<String>(pathKey) != null && endOfStream) {
                        val path = stream.removeProperty<String>(pathKey) ?: "/"
                        if (path.startsWith("/spmc.SpmcService/BidiStream")) {
                            activeStreams.remove(streamId)?.second?.stop()
                            val trailers = DefaultHttp2Headers(false).set(GRPC_STATUS_HEADER, GRPC_STATUS_OK)
                            encoder().writeHeaders(ctx, streamId, trailers, 0, true, ctx.voidPromise())
                            ctx.flush()
                        } else {
                            handleStream(ctx, stream, path)
                        }
                        return
                    }
                    val path = headers.path()?.toString() ?: "/"
                    if (path.startsWith("/spmc.SpmcService/BidiStream")) {
                        if (endOfStream) {
                            sendH2GrpcSingle(ctx, stream.id())
                        } else {
                            stream.setProperty(pathKey, path)
                            startH2GrpcStream(ctx, stream)
                        }
                        return
                    }
                    if (endOfStream) {
                        handleStream(ctx, stream, path)
                    } else {
                        stream.setProperty(pathKey, path)
                    }
                }

                override fun onDataRead(
                    ctx: ChannelHandlerContext,
                    streamId: Int,
                    data: ByteBuf,
                    padding: Int,
                    endOfStream: Boolean
                ): Int {
                    val processed = data.readableBytes() + padding
                    if (endOfStream) {
                        val stream = connection.stream(streamId)
                        val path = stream?.removeProperty<String>(pathKey)
                        if (stream != null && path != null) {
                            if (path.startsWith("/spmc.SpmcService/BidiStream")) {
                                activeStreams.remove(streamId)?.second?.stop()
                                val trailers = DefaultHttp2Headers(false).set(GRPC_STATUS_HEADER, GRPC_STATUS_OK)
                                encoder().writeHeaders(ctx, streamId, trailers, 0, true, ctx.voidPromise())
                                ctx.flush()
                            } else {
                                handleStream(ctx, stream, path)
                            }
                        }
                    }
                    return processed
                }

                override fun onRstStreamRead(ctx: ChannelHandlerContext, streamId: Int, errorCode: Long) {
                    activeStreams.remove(streamId)?.second?.stop()
                }

                private fun handleStream(ctx: ChannelHandlerContext, stream: Http2Stream, path: String) {
                    when {
                        path.startsWith("/spmc.SpmcService/Unary") || path.startsWith("/spmc.SpmcService/ClientStream") ->
                            sendH2GrpcSingle(ctx, stream.id())
                        path.startsWith("/spmc.SpmcService/ServerStream") ->
                            startH2GrpcStream(ctx, stream)
                        path.startsWith("/spmc/stream") -> startH2Burst(ctx, stream, parseStreamSpec(path))
                        path.startsWith("/metrics") -> sendH2Metrics(ctx, stream.id())
                        else -> sendH2Single(ctx, stream.id())
                    }
                }

                private fun sendH2GrpcSingle(ctx: ChannelHandlerContext, streamId: Int) {
                    val grpcSize = 5 + spmc.slotPayloadSize
                    val buf = ctx.alloc().directBuffer(grpcSize)
                    try {
                        readLatestGrpcFrame(spmc, buf)
                    } catch (t: Throwable) {
                        buf.release()
                        throw t
                    }
                    val h = DefaultHttp2Headers(false).status(STATUS_200)
                        .set(HttpHeaderNames.CONTENT_TYPE, GRPC_TYPE)
                    val trailers = DefaultHttp2Headers(false).set(GRPC_STATUS_HEADER, GRPC_STATUS_OK)
                    encoder().writeHeaders(ctx, streamId, h, 0, false, ctx.voidPromise())
                    encoder().writeData(ctx, streamId, buf, 0, false, ctx.voidPromise())
                    encoder().writeHeaders(ctx, streamId, trailers, 0, true, ctx.voidPromise())
                    metrics.httpRequests.increment()
                    metrics.bytesSent.add(grpcSize.toLong())
                }

                private fun startH2GrpcStream(ctx: ChannelHandlerContext, stream: Http2Stream) {
                    val h = DefaultHttp2Headers(false).status(STATUS_200)
                        .set(HttpHeaderNames.CONTENT_TYPE, GRPC_TYPE)
                    encoder().writeHeaders(ctx, stream.id(), h, 0, false, ctx.voidPromise())
                    ctx.flush()
                    metrics.httpRequests.increment()

                    val grpcFrameSize = 5 + spmc.slotPayloadSize
                    val pump = AsyncByteStreamPump(
                        spmc = spmc,
                        batchFrames = 64,
                        isWritableFn = { c ->
                            c.channel().isWritable &&
                                stream.state() != Http2Stream.State.CLOSED &&
                                stream.state() != Http2Stream.State.HALF_CLOSED_LOCAL &&
                                encoder().flowController().isWritable(stream)
                        },
                        writeBatchFn = { c, rawBuf, _, _ ->
                            val count = rawBuf.readableBytes() / spmc.slotPayloadSize
                            val gBuf = c.alloc().directBuffer(count * grpcFrameSize)
                            try {
                                wrapBatchAsGrpc(rawBuf, count, spmc.slotPayloadSize, gBuf)
                            } catch (t: Throwable) {
                                gBuf.release()
                                throw t
                            } finally {
                                rawBuf.release()
                            }
                            encoder().writeData(c, stream.id(), gBuf, 0, false, c.newPromise())
                        },
                        onFinishFn = { c ->
                            activeStreams.remove(stream.id())
                            val trailers = DefaultHttp2Headers(false).set(GRPC_STATUS_HEADER, GRPC_STATUS_OK)
                            encoder().writeHeaders(c, stream.id(), trailers, 0, true, c.voidPromise())
                            c.flush()
                        },
                        onBytesFn = { frames, _ -> metrics.bytesSent.add(frames.toLong() * grpcFrameSize) },
                        continuous = true,
                        totalFrames = 0
                    )
                    stream.setProperty(pumpKey, pump)
                    activeStreams[stream.id()] = Pair(ctx, pump)
                    pump.schedule(ctx)
                }

                private fun sendH2Single(ctx: ChannelHandlerContext, streamId: Int) {
                    val buf = ctx.alloc().directBuffer(spmc.slotPayloadSize)
                    val len = try {
                        spmc.readLatestInto(buf)
                    } catch (t: Throwable) {
                        buf.release()
                        throw t
                    }
                    val h = DefaultHttp2Headers(false).status(STATUS_200)
                        .set(HttpHeaderNames.CONTENT_TYPE, OCTET_STREAM)
                        .setInt(HttpHeaderNames.CONTENT_LENGTH, len)
                    encoder().writeHeaders(ctx, streamId, h, 0, false, ctx.voidPromise())
                    encoder().writeData(ctx, streamId, buf, 0, true, ctx.voidPromise())
                    metrics.httpRequests.increment()
                    metrics.bytesSent.add(len.toLong())
                }

                private fun startH2Burst(ctx: ChannelHandlerContext, stream: Http2Stream, spec: StreamRequestSpec) {
                    val h = DefaultHttp2Headers(false).status(STATUS_200)
                        .set(HttpHeaderNames.CONTENT_TYPE, OCTET_STREAM)
                    if (!spec.continuous) {
                        h.setLong(HttpHeaderNames.CONTENT_LENGTH, spec.count.toLong() * spmc.slotPayloadSize)
                    }
                    encoder().writeHeaders(ctx, stream.id(), h, 0, false, ctx.voidPromise())
                    ctx.flush()
                    metrics.httpRequests.increment()

                    val pump = AsyncByteStreamPump(
                        spmc = spmc,
                        batchFrames = 256,
                        isWritableFn = { c ->
                            c.channel().isWritable &&
                                stream.state() != Http2Stream.State.CLOSED &&
                                stream.state() != Http2Stream.State.HALF_CLOSED_LOCAL &&
                                encoder().flowController().isWritable(stream)
                        },
                        writeBatchFn = { c, buf, _, isLast ->
                            encoder().writeData(c, stream.id(), buf, 0, isLast, c.newPromise())
                        },
                        onFinishFn = { activeStreams.remove(stream.id()) },
                        onBytesFn = { _, bytes -> metrics.bytesSent.add(bytes.toLong()) },
                        continuous = spec.continuous,
                        totalFrames = spec.count
                    )
                    stream.setProperty(pumpKey, pump)
                    activeStreams[stream.id()] = Pair(ctx, pump)
                    pump.schedule(ctx)
                }

                private fun sendH2Metrics(ctx: ChannelHandlerContext, streamId: Int) {
                    val json = metrics.toJson("HTTP/2", spmc).toByteArray(Charsets.UTF_8)
                    val buf = ctx.alloc().directBuffer(json.size).writeBytes(json)
                    val h = DefaultHttp2Headers(false).status(STATUS_200)
                        .set(HttpHeaderNames.CONTENT_TYPE, JSON_TYPE)
                        .setInt(HttpHeaderNames.CONTENT_LENGTH, json.size)
                    encoder().writeHeaders(ctx, streamId, h, 0, false, ctx.voidPromise())
                    encoder().writeData(ctx, streamId, buf, 0, true, ctx.voidPromise())
                    ctx.flush()
                }
            })
        }

        override fun channelWritabilityChanged(ctx: ChannelHandlerContext) {
            if (ctx.channel().isWritable && activeStreams.isNotEmpty()) {
                for ((_, entry) in activeStreams) {
                    entry.second.schedule(entry.first)
                }
            }
            super.channelWritabilityChanged(ctx)
        }

        override fun channelInactive(ctx: ChannelHandlerContext) {
            for ((_, entry) in activeStreams) {
                entry.second.stop()
            }
            activeStreams.clear()
            super.channelInactive(ctx)
        }
    }
}

class FastAlpnTlsInitializer(
    private val sslCtx: SslContext,
    private val spmc: SpmcBuffer,
    private val metrics: ServerMetricsCounters
) : ChannelInitializer<Channel>() {
    override fun initChannel(ch: Channel) {
        ch.pipeline().addLast(sslCtx.newHandler(ch.alloc()))
        ch.pipeline().addLast(object : ApplicationProtocolNegotiationHandler(ApplicationProtocolNames.HTTP_1_1) {
            override fun configurePipeline(ctx: ChannelHandlerContext, protocol: String) {
                if (ApplicationProtocolNames.HTTP_2 == protocol) {
                    ctx.pipeline().addLast(createFastHttp2ConnectionHandler(spmc, metrics))
                } else {
                    ctx.pipeline().addLast(
                        HttpServerCodec(4096, 8192, 8192, false),
                        FastHttp1OrWsHandler(spmc, metrics, isTls = true)
                    )
                }
            }
        })
    }
}
