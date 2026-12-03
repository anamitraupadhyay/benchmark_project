package com.example.perf

import com.example.common.*
import io.netty.bootstrap.Bootstrap
import io.netty.bootstrap.ServerBootstrap
import io.netty.buffer.PooledByteBufAllocator
import io.netty.channel.Channel
import io.netty.channel.ChannelInitializer
import io.netty.channel.ChannelOption
import io.netty.channel.WriteBufferWaterMark
import io.netty.channel.epoll.Epoll
import io.netty.channel.epoll.EpollChannelOption
import io.netty.channel.epoll.EpollDatagramChannel
import io.netty.channel.epoll.EpollEventLoopGroup
import io.netty.channel.epoll.EpollServerSocketChannel
import io.netty.channel.nio.NioEventLoopGroup
import io.netty.channel.socket.SocketChannel
import io.netty.channel.socket.nio.NioDatagramChannel
import io.netty.channel.socket.nio.NioServerSocketChannel
import io.netty.handler.codec.http.HttpServerCodec
import io.netty.handler.ssl.ApplicationProtocolConfig
import io.netty.handler.ssl.ApplicationProtocolNames
import io.netty.handler.ssl.SslContextBuilder
import io.netty.handler.ssl.SslProvider
import io.netty.incubator.codec.http3.Http3
import io.netty.incubator.codec.quic.QuicSslContextBuilder
import java.net.InetSocketAddress
import java.util.concurrent.TimeUnit

/**
 * Performant Kotlin Netty server:
 * - Linux Epoll native transport + SO_REUSEPORT across all cores (TCP + UDP/QUIC)
 * - PooledByteBufAllocator direct off-heap buffers
 * - Cache-line isolated DirectOffHeapSpmcBuffer (ByteBuffer.allocateDirect + VarHandle)
 * - Zero-aggregator HTTP/1.1 pipeline & zero-child-channel Http2ConnectionHandler
 * - Inline Epoll EventLoop execution (no virtual-thread dispatch overhead)
 */
object KotlinPerformantServer {
    @JvmStatic
    fun main(args: Array<String>) {
        val http1Port = args.getOrNull(0)?.toIntOrNull() ?: 9084
        val h2cPort = args.getOrNull(1)?.toIntOrNull() ?: 9184
        val tlsQuicPort = args.getOrNull(2)?.toIntOrNull() ?: 9444

        val cert = CertUtil.ensureSelfSignedCert("kotlin-perf")
        val spmc = DirectOffHeapSpmcBuffer(capacity = 65536, slotPayloadSize = 64)
        val metrics = ServerMetricsCounters("KOTLIN PERFORMANT")
        spmc.start()

        val useEpoll = Epoll.isAvailable()
        val cores = Runtime.getRuntime().availableProcessors()
        val bossGroup = if (useEpoll) EpollEventLoopGroup(cores) else NioEventLoopGroup(1)
        val workerGroup = if (useEpoll) EpollEventLoopGroup(cores) else NioEventLoopGroup(cores)
        val quicGroup = if (useEpoll) EpollEventLoopGroup(cores) else NioEventLoopGroup(cores)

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

        fun configureTcpBoot(boot: ServerBootstrap): ServerBootstrap {
            boot.group(bossGroup, workerGroup)
                .channel(if (useEpoll) EpollServerSocketChannel::class.java else NioServerSocketChannel::class.java)
                .option(ChannelOption.SO_BACKLOG, 65535)
                .option(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT)
                .childOption(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childOption(ChannelOption.WRITE_BUFFER_WATER_MARK, WriteBufferWaterMark(32 * 1024, 128 * 1024))
            if (useEpoll) {
                boot.option(EpollChannelOption.SO_REUSEPORT, true)
            }
            return boot
        }

        try {
            val http1Boot = configureTcpBoot(ServerBootstrap()).childHandler(object : ChannelInitializer<SocketChannel>() {
                override fun initChannel(ch: SocketChannel) {
                    ch.pipeline().addLast(
                        HttpServerCodec(4096, 8192, 8192, false),
                        FastHttp1OrWsHandler(spmc, metrics, isTls = false)
                    )
                }
            })

            val h2cBoot = configureTcpBoot(ServerBootstrap()).childHandler(object : ChannelInitializer<SocketChannel>() {
                override fun initChannel(ch: SocketChannel) {
                    ch.pipeline().addLast(createFastHttp2ConnectionHandler(spmc, metrics))
                }
            })

            val tlsBoot = configureTcpBoot(ServerBootstrap()).childHandler(
                FastAlpnTlsInitializer(tcpSslCtx, spmc, metrics)
            )

            val quicBoot = Bootstrap()
                .group(quicGroup)
                .channel(if (useEpoll) EpollDatagramChannel::class.java else NioDatagramChannel::class.java)
                .option(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT)
                .handler(object : ChannelInitializer<Channel>() {
                    override fun initChannel(ch: Channel) {
                        ch.pipeline().addLast(
                            Http3.newQuicServerCodecBuilder()
                                .sslContext(quicSslCtx)
                                .maxIdleTimeout(30, TimeUnit.SECONDS)
                                .initialMaxData(32_000_000)
                                .initialMaxStreamDataBidirectionalLocal(8_000_000)
                                .initialMaxStreamDataBidirectionalRemote(8_000_000)
                                .initialMaxStreamDataUnidirectional(8_000_000)
                                .initialMaxStreamsBidirectional(2048)
                                .initialMaxStreamsUnidirectional(2048)
                                .handler(createHttp3QuicChannelInitializer(spmc, metrics, offload = null))
                                .build()
                        )
                    }
                })
            if (useEpoll) {
                quicBoot.option(EpollChannelOption.SO_REUSEPORT, true)
            }

            val bindCount = if (useEpoll) cores else 1
            val tcpChannels = mutableListOf<Channel>()
            for (i in 0 until bindCount) {
                tcpChannels.add(http1Boot.bind(http1Port).sync().channel())
                tcpChannels.add(h2cBoot.bind(h2cPort).sync().channel())
                tcpChannels.add(tlsBoot.bind(tlsQuicPort).sync().channel())
            }

            val quicChannels = mutableListOf<Channel>()
            for (i in 0 until bindCount) {
                quicChannels.add(quicBoot.bind(InetSocketAddress(tlsQuicPort)).sync().channel())
            }

            println("Kotlin Performant (epoll=$useEpoll, socketsPerPort=$bindCount) listening: HTTP/1.1+WS :$http1Port | h2c :$h2cPort | HTTPS(H1/H2/H3/WSS/WebTransport) :$tlsQuicPort")
            tcpChannels.forEach { it.closeFuture().sync() }
            quicChannels.forEach { it.closeFuture().sync() }
        } finally {
            spmc.stop()
            quicGroup.shutdownGracefully()
            workerGroup.shutdownGracefully()
            bossGroup.shutdownGracefully()
        }
    }
}
