package io.jonasg.kawa.http.metrics;

import io.jonasg.kawa.http.web.NettyHttpServer;
import io.jonasg.kawa.http.web.Router;

import java.util.Optional;
import java.util.function.Supplier;

/// Serves only the public `GET /metrics` scrape, on a port of its own so the admin port can stay
/// off the scrape network.
public final class MetricsServer implements AutoCloseable {

    private final NettyHttpServer http;

    public MetricsServer(String host, int port, Supplier<String> scrape) {
        var router = new Router();
        MetricsRoutes.register(router, scrape);
        this.http = new NettyHttpServer(host, port, router, null, request -> Optional.empty());
    }

    public void start() throws InterruptedException {
        http.start();
    }

    @Override
    public void close() {
        http.stop();
    }
}
