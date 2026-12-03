package com.example.java;

import com.example.common.*;
import io.netty.bootstrap.Bootstrap;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioDatagramChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http2.Http2FrameCodecBuilder;
import io.netty.handler.codec.http2.Http2Settings;
import io.netty.handler.ssl.ApplicationProtocolConfig;
import io.netty.handler.ssl.ApplicationProtocolNames;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;
import io.netty.incubator.codec.http3.Http3;
import io.netty.incubator.codec.quic.QuicSslContext;
import io.netty.incubator.codec.quic.QuicSslContextBuilder;

import java.lang.invoke.VarHandle;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;

/**
 * Normal Java 21 + Netty server (evolution of NettyEchoServer.java):
 * NioEventLoopGroup + Project Loom Virtual Threads + pure-Java AtomicLongArray SPMC ring buffer,
 * supporting HTTP/1.1, HTTP/2 (h2c + h2), HTTP/3, WebSocket, and WebTransport.
 */
public final class JavaNettySpmcServer {

    public static final class JavaSpmcRingBuffer implements SpmcBuffer {
        private final int capacity;
        private final int slotPayloadSize;
        private final int mask;
        private final AtomicLongArray stamps;
        private final byte[][] slots;
        private final AtomicLong publishedSeq = new AtomicLong(0L);
        private final LongAdder producedTotal = new LongAdder();
        private final LongAdder consumedTotal = new LongAdder();
        private final LongAdder lappedTotal = new LongAdder();
        private volatile boolean running = false;
        private Thread producerThread;

        public JavaSpmcRingBuffer(int capacity, int slotPayloadSize) {
            if (capacity <= 0 || (capacity & (capacity - 1)) != 0) {
                throw new IllegalArgumentException("Capacity must be power of 2");
            }
            this.capacity = capacity;
            this.slotPayloadSize = slotPayloadSize;
            this.mask = capacity - 1;
            this.stamps = new AtomicLongArray(capacity);
            this.slots = new byte[capacity][slotPayloadSize];
            byte[] template = "SPMC_JAVA_NETTY_FRAME_00000000000000000000000000".getBytes(StandardCharsets.US_ASCII);
            for (int i = 0; i < capacity; i++) {
                System.arraycopy(template, 0, slots[i], 16, Math.min(template.length, slotPayloadSize - 16));
            }
        }

        @Override public int getSlotPayloadSize() { return slotPayloadSize; }
        @Override public int getCapacity() { return capacity; }

        @Override
        public void start() {
            if (running) return;
            running = true;
            producerThread = new Thread(() -> {
                long seq = 0L;
                while (running) {
                    seq++;
                    int idx = (int) (seq & mask);
                    byte[] slot = slots[idx];
                    stamps.set(idx, (seq << 1) + 1L);
                    VarHandle.fullFence();
                    writeLongLE(slot, 0, seq);
                    writeLongLE(slot, 8, System.nanoTime());
                    stamps.set(idx, seq << 1);
                    publishedSeq.set(seq);
                    producedTotal.increment();
                    if ((seq & 0xFFFL) == 0L) {
                        Thread.yield();
                    }
                }
            }, "SpmcProducer-Java");
            producerThread.setDaemon(true);
            producerThread.setPriority(Thread.NORM_PRIORITY + 1);
            producerThread.start();
        }

        @Override
        public void stop() {
            running = false;
            if (producerThread != null) {
                try { producerThread.join(500); } catch (InterruptedException ignored) { }
            }
        }

        @Override
        public void close() { stop(); }

        @Override
        public byte[] readLatestBytes() {
            byte[] out = new byte[slotPayloadSize];
            while (running) {
                long head = publishedSeq.get();
                if (head <= 0L) {
                    Thread.onSpinWait();
                    continue;
                }
                if (tryCopySlot(head, out)) {
                    consumedTotal.increment();
                    return out;
                }
                Thread.onSpinWait();
            }
            return out;
        }

        @Override
        public int readLatestInto(ByteBuf dst) {
            dst.writeBytes(readLatestBytes());
            return slotPayloadSize;
        }

        @Override
        public int readNextBatchInto(long[] cursorRef, ByteBuf dst, int maxFrames) {
            long head = publishedSeq.get();
            if (head <= 0L) return 0;

            long nextSeq = cursorRef[0];
            if (nextSeq <= 0L) {
                nextSeq = head;
            } else if (head - nextSeq >= capacity) {
                long target = head - (capacity >>> 1);
                lappedTotal.add(target - nextSeq);
                nextSeq = target;
            }

            byte[] tmp = new byte[slotPayloadSize];
            int read = 0;
            int retries = 0;
            while (read < maxFrames && nextSeq <= head && running) {
                if (tryCopySlot(nextSeq, tmp)) {
                    dst.writeBytes(tmp);
                    read++;
                    nextSeq++;
                    retries = 0;
                } else {
                    head = publishedSeq.get();
                    if (head - nextSeq >= capacity) {
                        long target = head - (capacity >>> 1);
                        lappedTotal.add(target - nextSeq);
                        nextSeq = target;
                    } else {
                        if (++retries > 64) break;
                        Thread.onSpinWait();
                    }
                }
            }
            cursorRef[0] = nextSeq;
            if (read > 0) consumedTotal.add(read);
            return read;
        }

        private boolean tryCopySlot(long seq, byte[] dst) {
            int idx = (int) (seq & mask);
            long s1 = stamps.get(idx);
            if ((s1 & 1L) != 0L || (s1 >>> 1) != seq) return false;
            System.arraycopy(slots[idx], 0, dst, 0, slotPayloadSize);
            VarHandle.fullFence();
            long s2 = stamps.get(idx);
            return s1 == s2;
        }

        @Override
        public SpmcStatsSnapshot stats() {
            return new SpmcStatsSnapshot(
                publishedSeq.get(),
                producedTotal.sum(),
                consumedTotal.sum(),
                lappedTotal.sum()
            );
        }

        private static void writeLongLE(byte[] buf, int off, long v) {
            buf[off] = (byte) v;
            buf[off + 1] = (byte) (v >>> 8);
            buf[off + 2] = (byte) (v >>> 16);
            buf[off + 3] = (byte) (v >>> 24);
            buf[off + 4] = (byte) (v >>> 32);
            buf[off + 5] = (byte) (v >>> 40);
            buf[off + 6] = (byte) (v >>> 48);
            buf[off + 7] = (byte) (v >>> 56);
        }
    }

    public static void main(String[] args) throws Exception {
        int http1Port = args.length > 0 ? Integer.parseInt(args[0]) : 9085;
        int h2cPort = args.length > 1 ? Integer.parseInt(args[1]) : 9185;
        int tlsQuicPort = args.length > 2 ? Integer.parseInt(args[2]) : 9445;

        CertPair cert = CertUtil.INSTANCE.ensureSelfSignedCert("java-netty");
        SpmcBuffer spmc = new JavaSpmcRingBuffer(65536, 64);
        ServerMetricsCounters metrics = new ServerMetricsCounters("JAVA NETTY SPMC");
        spmc.start();

        EventLoopGroup bossGroup = new NioEventLoopGroup(1);
        EventLoopGroup workerGroup = new NioEventLoopGroup();
        EventLoopGroup quicGroup = new NioEventLoopGroup();
        ExecutorService virtualExecutor = Executors.newVirtualThreadPerTaskExecutor();

        metrics.startReporter(workerGroup, spmc);

        SslContext tcpSslCtx = SslContextBuilder.forServer(cert.getCertFile(), cert.getKeyFile())
            .sslProvider(SslProvider.JDK)
            .applicationProtocolConfig(new ApplicationProtocolConfig(
                ApplicationProtocolConfig.Protocol.ALPN,
                ApplicationProtocolConfig.SelectorFailureBehavior.NO_ADVERTISE,
                ApplicationProtocolConfig.SelectedListenerFailureBehavior.ACCEPT,
                ApplicationProtocolNames.HTTP_2,
                ApplicationProtocolNames.HTTP_1_1
            ))
            .build();

        QuicSslContext quicSslCtx = QuicSslContextBuilder.forServer(cert.getKeyFile(), null, cert.getCertFile())
            .applicationProtocols(Http3.supportedApplicationProtocols())
            .build();

        try {
            ServerBootstrap http1Boot = new ServerBootstrap()
                .group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 10000)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline().addLast(
                            new HttpServerCodec(),
                            new HttpObjectAggregator(65536),
                            new Http1AndWebSocketHandler(spmc, metrics, virtualExecutor, false)
                        );
                    }
                });

            ServerBootstrap h2cBoot = new ServerBootstrap()
                .group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 10000)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline().addLast(
                            Http2FrameCodecBuilder.forServer()
                                .initialSettings(new Http2Settings()
                                    .maxConcurrentStreams(1000)
                                    .initialWindowSize(4 * 1024 * 1024))
                                .build(),
                            NettyProtocolSupportKt.createHttp2ServerHandler(spmc, metrics, virtualExecutor)
                        );
                    }
                });

            ServerBootstrap tlsBoot = new ServerBootstrap()
                .group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 10000)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childHandler(new AlpnTlsInitializer(tcpSslCtx, spmc, metrics, virtualExecutor));

            var quicCodec = Http3.newQuicServerCodecBuilder()
                .sslContext(quicSslCtx)
                .maxIdleTimeout(30, TimeUnit.SECONDS)
                .initialMaxData(16_000_000)
                .initialMaxStreamDataBidirectionalLocal(4_000_000)
                .initialMaxStreamDataBidirectionalRemote(4_000_000)
                .initialMaxStreamDataUnidirectional(4_000_000)
                .initialMaxStreamsBidirectional(1024)
                .initialMaxStreamsUnidirectional(1024)
                .handler(NettyProtocolSupportKt.createHttp3QuicChannelInitializer(spmc, metrics, virtualExecutor))
                .build();

            Bootstrap quicBoot = new Bootstrap()
                .group(quicGroup)
                .channel(NioDatagramChannel.class)
                .handler(quicCodec);

            Channel ch1 = http1Boot.bind(http1Port).sync().channel();
            Channel ch2 = h2cBoot.bind(h2cPort).sync().channel();
            Channel ch3 = tlsBoot.bind(tlsQuicPort).sync().channel();
            Channel ch4 = quicBoot.bind(new InetSocketAddress(tlsQuicPort)).sync().channel();

            System.out.printf("Java Netty SPMC listening: HTTP/1.1+WS :%d | h2c :%d | HTTPS(H1/H2/H3/WSS/WebTransport) :%d%n",
                http1Port, h2cPort, tlsQuicPort);
            ch1.closeFuture().sync();
            ch2.closeFuture().sync();
            ch3.closeFuture().sync();
            ch4.closeFuture().sync();
        } finally {
            spmc.stop();
            virtualExecutor.shutdown();
            quicGroup.shutdownGracefully();
            workerGroup.shutdownGracefully();
            bossGroup.shutdownGracefully();
        }
    }
}
