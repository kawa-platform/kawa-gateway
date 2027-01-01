package io.jonasg.kawa.server.broker;

import io.jonasg.kawa.core.GatewayContext;
import io.jonasg.kawa.core.Interceptor;
import io.jonasg.kawa.core.InterceptorPipeline;
import io.jonasg.kawa.core.Response;
import io.jonasg.kawa.core.metrics.GatewayMetrics;
import io.jonasg.kawa.protocol.kafka.KafkaApiRegistry;
import io.jonasg.kawa.protocol.kafka.KafkaBodyCodec;
import io.jonasg.kawa.protocol.kafka.KafkaClientRequest;
import io.jonasg.kawa.protocol.kafka.KafkaFrameDecoder;
import io.jonasg.kawa.protocol.kafka.KafkaFrameEncoder;
import io.jonasg.kawa.protocol.kafka.KafkaHeader;
import io.jonasg.kawa.protocol.kafka.ResponseHeaderCodec;
import io.jonasg.kawa.server.netty.ClientSession;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.IoEventLoop;
import io.netty.channel.IoEventLoopGroup;
import io.netty.channel.IoHandlerFactory;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.SingleThreadIoEventLoop;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import org.apache.kafka.common.message.ApiVersionsRequestData;
import org.apache.kafka.common.message.ApiVersionsResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static org.assertj.core.api.Assertions.assertThat;

/// The latency of a forwarded request is recorded however fast the broker answers.
///
/// Simulated here: the broker's answer is handled before `send()` gets to continue after handing over its
/// write, as happens in production when the OS pauses the sending thread right there. The broker really does
/// answer at once; the test only controls the pause.
///
/// Two threads take part. The sending thread calls `send()` (in production the client connection's thread,
/// here the test thread). The broker connection's event loop writes the request and handles the response.
///
/// 1. The sending thread hands the write to the event loop and is paused, still inside `writeAndFlush`.
/// 2. The event loop writes the request.
/// 3. The broker answers.
/// 4. The event loop handles the response.
/// 5. The sending thread continues.
class BrokerClientLatencyTest {

    private static final short API_VERSION = 3;

    private final ResponseHeaderCodec responseHeaderCodec = new ResponseHeaderCodec();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private EventLoopGroup fakeBrokerGroup;
    private EventLoopGroup brokerConnectionGroup;
    private KafkaBodyCodec codec;

    @BeforeEach
    void setUp() {
        fakeBrokerGroup = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        brokerConnectionGroup = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory()) {
            @Override
            protected IoEventLoop newChild(Executor executor, IoHandlerFactory ioHandlerFactory, Object... args) {
                return new SenderPausingEventLoop(this, executor, ioHandlerFactory);
            }
        };
        codec = new KafkaBodyCodec(KafkaApiRegistry.create());
    }

    @AfterEach
    void tearDown() {
        brokerConnectionGroup.shutdownGracefully();
        fakeBrokerGroup.shutdownGracefully();
    }

    @Test
    void recordsTheLatencyOfARequestHoweverFastTheBrokerAnswers() {
        // given a sending thread that is paused after handing over its write until the response has been handled
        var brokerConnectionLoop = (SenderPausingEventLoop) brokerConnectionGroup.next();
        var responseHandled = new CountDownLatch(1);
        Interceptor signalsHandledResponse = new Interceptor() {
            @Override
            public void onResponse(GatewayContext context, Response response) {
                // called midway through handling the response; the queued task runs only after all of it is done
                brokerConnectionLoop.execute(responseHandled::countDown);
            }
        };
        BrokerClient brokerClient = brokerClient(startFakeBroker(), signalsHandledResponse);
        var clientChannel = new EmbeddedChannel();
        brokerConnectionLoop.pauseSenderAtNextWrite(brokerClient::connected, responseHandled);

        // when
        brokerClient.send(new ClientSession(clientChannel), new GatewayContext("client", System.nanoTime()), apiVersions());

        // then
        assertThat(brokerConnectionLoop.responseHandledWhileSenderPaused)
                .withFailMessage(() -> "The response was not handled within 5s while the sending thread was paused, so the race was not forced")
                .isTrue();
        assertThat(clientChannel.outboundMessages())
                .withFailMessage(() -> "The client got no response")
                .hasSize(1);
        assertRecordedOnce("kawa.request.duration");
        assertRecordedOnce("kawa.request.broker.duration");
        assertRecordedOnce("kawa.request.gateway.duration");
    }

    private void assertRecordedOnce(String meter) {
        Timer timer = registry.find(meter).tag("api", "ApiVersions").timer();
        long count = timer == null ? 0 : timer.count();
        assertThat(count)
                .withFailMessage(() -> "Expected one " + meter + " observation for the answered ApiVersions request but found " + count)
                .isEqualTo(1);
    }

    private BrokerClient brokerClient(Channel broker, Interceptor interceptor) {
        int port = ((InetSocketAddress) broker.localAddress()).getPort();
        return new BrokerClient(1, "localhost", port, brokerConnectionGroup, codec, new InterceptorPipeline(List.of(interceptor)),
                new GatewayMetrics(registry), BrokerConnectionSettings.PLAINTEXT);
    }

    private static KafkaClientRequest apiVersions() {
        return KafkaClientRequest.of(
                KafkaHeader.of(ApiKeys.API_VERSIONS.id, API_VERSION, 1, "test-client"),
                new ApiVersionsRequestData().setClientSoftwareName("test"));
    }

    /// A fake broker that answers every ApiVersions request at once.
    private Channel startFakeBroker() {
        var bs = new ServerBootstrap();
        bs.group(fakeBrokerGroup)
                .channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline().addLast(new KafkaFrameDecoder());
                        ch.pipeline().addLast(new KafkaFrameEncoder());
                        ch.pipeline().addLast(new ChannelInboundHandlerAdapter() {
                            @Override
                            public void channelRead(ChannelHandlerContext ctx, Object msg) {
                                ByteBuf buf = (ByteBuf) msg;
                                int correlationId = buf.getInt(buf.readerIndex() + 4);
                                buf.release();
                                respond(ctx, correlationId);
                            }
                        });
                    }
                });
        try {
            return bs.bind(0).sync().channel();
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private void respond(ChannelHandlerContext ctx, int correlationId) {
        KafkaHeader header = KafkaHeader.of(ApiKeys.API_VERSIONS.id, API_VERSION, correlationId, "test-broker");
        ByteBuf out = ctx.alloc().buffer();
        responseHeaderCodec.encode(out, header.responseHeaderVersion(), correlationId);
        codec.encodeResponse(API_VERSION, new ApiVersionsResponseData().setErrorCode(Errors.NONE.code()), out);
        ctx.writeAndFlush(out);
    }

    /// The broker connection's event loop, able to pause the sending thread just after it has handed over a
    /// write. Handing over is a call to `execute`, made by the sending thread from inside `writeAndFlush`.
    private static final class SenderPausingEventLoop extends SingleThreadIoEventLoop {

        private volatile Thread senderToPause;
        private volatile BooleanSupplier connectionEstablished;
        private volatile CountDownLatch resumeSignal;
        private volatile boolean responseHandledWhileSenderPaused;

        private SenderPausingEventLoop(IoEventLoopGroup parent, Executor executor, IoHandlerFactory ioHandlerFactory) {
            super(parent, executor, ioHandlerFactory);
        }

        /// To be called by the sending thread itself, before `send()`. `send()` first connects, which also
        /// hands tasks to this loop; the first task handed over once connected is the write.
        private void pauseSenderAtNextWrite(BooleanSupplier connectionEstablished, CountDownLatch resumeSignal) {
            this.connectionEstablished = connectionEstablished;
            this.resumeSignal = resumeSignal;
            this.senderToPause = Thread.currentThread();
        }

        @Override
        public void execute(Runnable task) {
            super.execute(task);
            if (Thread.currentThread() != senderToPause || !connectionEstablished.getAsBoolean()) {
                return;
            }
            senderToPause = null;
            try {
                // Waits for the signal, not for a fixed time: the 5s only stops a broken test from hanging.
                // A timeout is recorded rather than thrown, as netty would swallow the exception.
                responseHandledWhileSenderPaused = resumeSignal.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
