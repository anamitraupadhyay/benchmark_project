package com.example;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

public class NettyEchoServer {

    private static final LongAdder requestsProcessed = new LongAdder();
    private static final LongAdder errorsEncountered = new LongAdder();
    private static final AtomicLong globalFileId = new AtomicLong(0);
    private static long lastRequests = 0;
    
    private static final ByteBuf OK_RESPONSE = Unpooled.unreleasableBuffer(
            Unpooled.copiedBuffer("OK".getBytes())
    );

    public static void main(String[] args) throws Exception {
        EventLoopGroup bossGroup = new NioEventLoopGroup(1);
        EventLoopGroup workerGroup = new NioEventLoopGroup(); 
        
        ExecutorService virtualThreadExecutor = Executors.newVirtualThreadPerTaskExecutor();
        
        Path tempDir = Paths.get(System.getProperty("java.io.tmpdir"));
        byte[] fileData = "nasa_level_engineering_test_payload".getBytes();

        startMetricsReporter(workerGroup);

        try {
            ServerBootstrap b = new ServerBootstrap();
            b.group(bossGroup, workerGroup)
             .channel(NioServerSocketChannel.class)
             .childOption(ChannelOption.TCP_NODELAY, true)
             .childOption(ChannelOption.SO_KEEPALIVE, true)
             .childHandler(new ChannelInitializer<SocketChannel>() {
                 @Override
                 public void initChannel(SocketChannel ch) {
                     ch.pipeline().addLast(new ChannelInboundHandlerAdapter() {
                         @Override
                         public void channelRead(ChannelHandlerContext ctx, Object msg) {
                             ByteBuf in = (ByteBuf) msg;
                             in.release(); 

                             virtualThreadExecutor.submit(() -> {
                                 try {
                                     long fileId = globalFileId.incrementAndGet();
                                     Path tempFile = tempDir.resolve("netty_io_" + fileId + ".tmp");
                                     
                                     Files.write(tempFile, fileData);
                                     Files.delete(tempFile);
                                     
                                     ctx.writeAndFlush(OK_RESPONSE.retainedDuplicate());
                                     requestsProcessed.increment();
                                 } catch (Exception e) {
                                     errorsEncountered.increment();
                                 }
                             });
                         }

                         @Override
                         public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                             ctx.close();
                         }
                     });
                 }
             });

            ChannelFuture f = b.bind(8081).sync();
            System.out.println("🚀 Netty I/O Server listening on :8081");
            f.channel().closeFuture().sync();
        } finally {
            virtualThreadExecutor.shutdown();
            workerGroup.shutdownGracefully();
            bossGroup.shutdownGracefully();
        }
    }

    private static void startMetricsReporter(EventLoopGroup group) {
        group.scheduleAtFixedRate(() -> {
            long currentReqs = requestsProcessed.sum();
            long currentErrs = errorsEncountered.sum();
            
            System.out.printf("[NETTY METRICS] Throughput: %d req/sec | Total Errors: %d%n", 
                currentReqs - lastRequests, currentErrs);
                
            lastRequests = currentReqs;
        }, 1, 1, TimeUnit.SECONDS);
    }
}