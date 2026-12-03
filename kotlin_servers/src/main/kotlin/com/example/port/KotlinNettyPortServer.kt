package com.example.port

import com.example.common.*
import io.netty.bootstrap.Bootstrap
import io.netty.bootstrap.ServerBootstrap
import io.netty.channel.ChannelInitializer
import io.netty.channel.ChannelOption
import io.netty.channel.nio.NioEventLoopGroup
import io.netty.channel.socket.SocketChannel
import io.netty.channel.socket.nio.NioDatagramChannel
import io.netty.channel.socket.nio.NioServerSocketChannel
import io.netty.handler.codec.http.HttpObjectAggregator
import io.netty.handler.codec.http.HttpServerCodec
import io.netty.handler.codec.http2.Http2FrameCodecBuilder
import io.netty.handler.codec.http2.Http2Settings
import io.netty.handler.ssl.ApplicationProtocolConfig
import io.netty.handler.ssl.ApplicationProtocolNames
import io.netty.handler.ssl.SslContextBuilder
import io.netty.handler.ssl.SslProvider
import io.netty.incubator.codec.http3.Http3
import io.netty.incubator.codec.quic.QuicSslContextBuilder
import java.net.InetSocketAddress
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * Direct Kotlin port of the original NettyEchoServer.java architecture:
 * NioEventLoopGroup + Project Loom Virtual Threads + Managed heap SPMC ring buffer,
 * extended for HTTP/1.1, HTTP/2 (h2c + h2), HTTP/3, WebSocket, and WebTransport.
 */
object KotlinNettyPortServer {
    @JvmStatic
    fun main(args: Array<String>) {
        val http1Port = args.getOrNull(0)?.toIntOrNull() ?: 9083
        val h2cPort = args.getOrNull(1)?.toIntOrNull() ?: 9183
        val tlsQuicPort = args.getOrNull(2)?.toIntOrNull() ?: 9443

        val cert = CertUtil.ensureSelfSignedCert("kotlin-port")
        val spmc = ManagedKotlinSpmcBuffer(capacity = 65536, slotPayloadSize = 64)
        val metrics = ServerMetricsCounters("KOTLIN NETTY PORT")
        spmc.start()

        val bossGroup = NioEventLoopGroup(1)
        val workerGroup = NioEventLoopGroup()
        val quicGroup = NioEventLoopGroup()
        val virtualExecutor = Executors.newVirtualThreadPerTaskExecutor()

        metrics.startReporter(workerGroup, spmc)

        val tcpSslCtx = SslContextBuilder.forServer(cert.certFile, cert.keyFile)
            .sslProvider(SslProvider.JDK)
            .applicationProtocolConfig(
                ApplicationProtocolConfig(
                    ApplicationProtocolConfig.Protocol.ALPN,
                    ApplicationProtocolConfig.SelectorFailureBehavior.NO_ADVERTISE,
                    ApplicationProtocolConfig.SelectedListenerFailureBehavior.ACCEPT,
                    ApplicationProtocolNames.HTTP_2,
                    ApplicationProtocolNames.HTTP_1_1
                )
            )
            .build()

        val quicSslCtx = QuicSslContextBuilder.forServer(cert.keyFile, null, cert.certFile)
            .applicationProtocols(*Http3.supportedApplicationProtocols())
            .build()

        try {
            // 1. Cleartext HTTP/1.1 + WebSocket (ws://)
            val http1Boot = ServerBootstrap()
                .group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel::class.java)
                .option(ChannelOption.SO_BACKLOG, 10000)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childHandler(object : ChannelInitializer<SocketChannel>() {
                    override fun initChannel(ch: SocketChannel) {
                        ch.pipeline().addLast(
                            HttpServerCodec(),
                            HttpObjectAggregator(65536),
                            Http1AndWebSocketHandler(spmc, metrics, virtualExecutor, isTls = false)
                        )
                    }
                })

            // 2. Cleartext HTTP/2 (h2c)
            val h2cBoot = ServerBootstrap()
                .group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel::class.java)
                .option(ChannelOption.SO_BACKLOG, 10000)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childHandler(object : ChannelInitializer<SocketChannel>() {
                    override fun initChannel(ch: SocketChannel) {
                        val h2Codec = Http2FrameCodecBuilder.forServer()
                            .initialSettings(
                                Http2Settings()
                                    .maxConcurrentStreams(1000)
                                    .initialWindowSize(4 * 1024 * 1024)
                            )
                            .build()
                        ch.pipeline().addLast(h2Codec, createHttp2ServerHandler(spmc, metrics, virtualExecutor))
                    }
                })

            // 3. TLS TCP (HTTPS HTTP/1.1 + HTTP/2 h2 + WSS)
            val tlsBoot = ServerBootstrap()
                .group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel::class.java)
                .option(ChannelOption.SO_BACKLOG, 10000)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childHandler(AlpnTlsInitializer(tcpSslCtx, spmc, metrics, virtualExecutor))

            // 4. QUIC UDP (HTTP/3 + WebTransport)
            val quicCodec = Http3.newQuicServerCodecBuilder()
                .sslContext(quicSslCtx)
                .maxIdleTimeout(30, TimeUnit.SECONDS)
                .initialMaxData(16_000_000)
                .initialMaxStreamDataBidirectionalLocal(4_000_000)
                .initialMaxStreamDataBidirectionalRemote(4_000_000)
                .initialMaxStreamDataUnidirectional(4_000_000)
                .initialMaxStreamsBidirectional(1024)
                .initialMaxStreamsUnidirectional(1024)
                .handler(createHttp3QuicChannelInitializer(spmc, metrics, virtualExecutor))
                .build()

            val quicBoot = Bootstrap()
                .group(quicGroup)
                .channel(NioDatagramChannel::class.java)
                .handler(quicCodec)

            val ch1 = http1Boot.bind(http1Port).sync().channel()
            val ch2 = h2cBoot.bind(h2cPort).sync().channel()
            val ch3 = tlsBoot.bind(tlsQuicPort).sync().channel()
            val ch4 = quicBoot.bind(InetSocketAddress(tlsQuicPort)).sync().channel()

            println("Kotlin Netty Port listening: HTTP/1.1+WS :$http1Port | h2c :$h2cPort | HTTPS(H1/H2/H3/WSS/WebTransport) :$tlsQuicPort")
            ch1.closeFuture().sync()
            ch2.closeFuture().sync()
            ch3.closeFuture().sync()
            ch4.closeFuture().sync()
        } finally {
            spmc.stop()
            virtualExecutor.shutdown()
            quicGroup.shutdownGracefully()
            workerGroup.shutdownGracefully()
            bossGroup.shutdownGracefully()
        }
    }
}
