package io.jonasg.kawa.http.metrics;

import io.jonasg.kawa.http.web.Router;

import java.util.function.Supplier;

/// Registers the unauthenticated `GET /metrics` Prometheus scrape on a [Router]. A gateway with
/// metrics switched off does not register it, so the route answers `404`.
public final class MetricsRoutes {

    private static final String PROMETHEUS_TEXT = "text/plain; version=0.0.4; charset=utf-8";

    private MetricsRoutes() {
    }

    /// @param scrape renders the current meters in the Prometheus text format
    public static void register(Router router, Supplier<String> scrape) {
        router.publicGet("/metrics", _ -> Router.Response.raw(200, scrape.get(), PROMETHEUS_TEXT));
    }
}
