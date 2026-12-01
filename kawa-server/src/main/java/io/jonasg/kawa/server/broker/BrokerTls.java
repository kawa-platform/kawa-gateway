package io.jonasg.kawa.server.broker;

import io.jonasg.kawa.config.TlsConfig;
import io.jonasg.kawa.server.tls.TlsStores;
import io.netty.buffer.ByteBufAllocator;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslHandler;

/// TLS for the gateway's own connections to the brokers: one client [SslContext], built once from
/// a cluster's [TlsConfig], that hands out an [SslHandler] per connection. The stores are read by
/// [TlsStores].
public final class BrokerTls {

    private final SslContext context;

    private BrokerTls(SslContext context) {
        this.context = context;
    }

    /// Loads the stores. Fails with the store's location and the reason when one cannot be read.
    public static BrokerTls from(TlsConfig config) {
        SslContextBuilder builder = SslContextBuilder.forClient()
                .endpointIdentificationAlgorithm(config.verifyHostname() ? "HTTPS" : null);
        TlsStores.trust(builder, config.truststore());
        if (config.keystore() != null) {
            TlsStores.identity(builder, config.keystore());
        }
        try {
            return new BrokerTls(builder.build());
        } catch (Exception e) {
            throw new IllegalArgumentException("Cannot set up TLS to the brokers: " + e.getMessage(), e);
        }
    }

    /// A handler for a connection to `host`. Unless hostname verification is off, the handshake
    /// checks the broker's certificate names that host.
    public SslHandler newHandler(ByteBufAllocator alloc, String host, int port) {
        return context.newHandler(alloc, host, port);
    }
}
