package io.jonasg.kawa.core.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/// Micrometer facade for gateway observability. Instrumented by the transport layer
/// and by interceptors.
public final class GatewayMetrics {

    private static final Duration TOTAL_MIN = Duration.ofNanos(100_000);
    private static final Duration TOTAL_MAX = Duration.ofSeconds(10);
    private static final Duration GATEWAY_MIN = Duration.ofNanos(1_000);
    private static final Duration GATEWAY_MAX = Duration.ofSeconds(1);

    private final MeterRegistry registry;
    private final AtomicInteger activeClientConnections = new AtomicInteger();
    private final AtomicInteger activeBrokerConnections = new AtomicInteger();
    private final Counter bytesIn;
    private final Counter bytesOut;

    // Meters per api (and result), looked up on every request. The sets are bounded (Kafka api names, a few
    // fixed results), so they are cached to keep `registry.counter(name, tags...)` off the hot path.
    private final Map<String, Map<String, Counter>> requests = new ConcurrentHashMap<>();
    private final Map<String, Map<String, Counter>> responses = new ConcurrentHashMap<>();
    private final Map<String, Timer> totalLatencies = new ConcurrentHashMap<>();
    private final Map<String, Timer> brokerLatencies = new ConcurrentHashMap<>();
    private final Map<String, Timer> gatewayLatencies = new ConcurrentHashMap<>();

    public GatewayMetrics(MeterRegistry registry) {
        this.registry = registry;
        registry.gauge("kawa.connections.client.active", activeClientConnections);
        registry.gauge("kawa.connections.broker.active", activeBrokerConnections);
        bytesIn = registry.counter("kawa.client.received.bytes");
        bytesOut = registry.counter("kawa.client.sent.bytes");
    }

    /// The registry the gateway's meters live in. A meter any module registers here is exposed
    /// wherever the registry is scraped.
    public MeterRegistry registry() {
        return registry;
    }

    public void request(
            String api,
            String result
    ) {
        counter(requests, "kawa.requests", api, result).increment();
    }

    public void response(
            String api,
            String result
    ) {
        counter(responses, "kawa.responses", api, result).increment();
    }

    /// Records the latency of a request forwarded to a broker: `totalNanos` is what the client waited,
    /// `brokerNanos` the part spent between the broker socket and the broker's response. The gateway's
    /// own share is the difference, recorded per request as its own observation.
    public void recordForwardedLatency(
            String api,
            long totalNanos,
            long brokerNanos
    ) {
        timer(totalLatencies, "kawa.request.duration", api, TOTAL_MIN, TOTAL_MAX).record(totalNanos, TimeUnit.NANOSECONDS);
        timer(brokerLatencies, "kawa.request.broker.duration", api, TOTAL_MIN, TOTAL_MAX)
                .record(brokerNanos, TimeUnit.NANOSECONDS);
        timer(gatewayLatencies, "kawa.request.gateway.duration", api, GATEWAY_MIN, GATEWAY_MAX)
                .record(Math.max(0, totalNanos - brokerNanos), TimeUnit.NANOSECONDS);
    }

    /// Records the latency of a request the gateway answered without a broker: all of it is gateway
    /// time, so total and gateway observe the same value and there is no broker observation.
    public void recordLocalLatency(
            String api,
            long nanos
    ) {
        timer(totalLatencies, "kawa.request.duration", api, TOTAL_MIN, TOTAL_MAX).record(nanos, TimeUnit.NANOSECONDS);
        timer(gatewayLatencies, "kawa.request.gateway.duration", api, GATEWAY_MIN, GATEWAY_MAX)
                .record(nanos, TimeUnit.NANOSECONDS);
    }

    private Timer timer(
            Map<String, Timer> cache,
            String name,
            String api,
            Duration min,
            Duration max
    ) {
        Timer timer = cache.get(api);
        if (timer == null) {
            timer = cache.computeIfAbsent(api, a -> Timer.builder(name)
                    .tag("api", a)
                    .publishPercentileHistogram()
                    .minimumExpectedValue(min)
                    .maximumExpectedValue(max)
                    .register(registry));
        }
        return timer;
    }

    private Counter counter(
            Map<String, Map<String, Counter>> cache,
            String name,
            String api,
            String result
    ) {
        Map<String, Counter> byResult = cache.get(api);
        if (byResult != null) {
            Counter counter = byResult.get(result);
            if (counter != null) {
                return counter;
            }
        }
        return cache.computeIfAbsent(api, _ -> new ConcurrentHashMap<>())
                .computeIfAbsent(result, _ -> registry.counter(name, "api", api, "result", result));
    }

    public void bytesIn(long bytes) {
        bytesIn.increment(bytes);
    }

    public void bytesOut(long bytes) {
        bytesOut.increment(bytes);
    }

    public void clientConnectionOpened() {
        activeClientConnections.incrementAndGet();
    }

    public void clientConnectionClosed() {
        activeClientConnections.decrementAndGet();
    }

    public void brokerConnectionOpened() {
        activeBrokerConnections.incrementAndGet();
    }

    public void brokerConnectionClosed() {
        activeBrokerConnections.decrementAndGet();
    }
}
