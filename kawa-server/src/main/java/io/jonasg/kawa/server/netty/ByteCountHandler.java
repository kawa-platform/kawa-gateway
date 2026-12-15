package io.jonasg.kawa.server.netty;

import io.jonasg.kawa.core.metrics.GatewayMetrics;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;

/// Counts the bytes a client channel receives and sends, as they cross the wire (so TLS records
/// included). Installed first in the pipeline.
@ChannelHandler.Sharable
final class ByteCountHandler extends ChannelDuplexHandler {

    private final GatewayMetrics metrics;

    ByteCountHandler(GatewayMetrics metrics) {
        this.metrics = metrics;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        if (msg instanceof ByteBuf buf) {
            metrics.bytesIn(buf.readableBytes());
        }
        super.channelRead(ctx, msg);
    }

    @Override
    public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
        if (msg instanceof ByteBuf buf) {
            metrics.bytesOut(buf.readableBytes());
        }
        super.write(ctx, msg, promise);
    }
}
