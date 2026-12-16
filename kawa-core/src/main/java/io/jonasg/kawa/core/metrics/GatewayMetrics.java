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

    private final MeterRegistry registry;
    private final AtomicInteger activeClientConnections = new AtomicInteger();
    private final AtomicInteger activeBrokerConnections = new AtomicInteger();
    private final Counter bytesIn;
    private final Counter bytesOut;

    // Meters per api (and result), looked up on every request. The sets are bounded (Kafka api names, a few
    // fixed results), so they are cached to keep `registry.counter(name, tags...)` off the hot path.
    private final Map<String, Map<String, Counter>> requests = new ConcurrentHashMap<>();
    private final Map<String, Map<String, Counter>> responses = new ConcurrentHashMap<>();
    private final Map<String, Timer> latencies = new ConcurrentHashMap<>();

    public GatewayMetrics(MeterRegistry registry) {
        this.registry = registry;
        registry.gauge("gateway.connections.client.active", activeClientConnections);
        registry.gauge("gateway.connections.broker.active", activeBrokerConnections);
        bytesIn = registry.counter("gateway.bytes.in");
        bytesOut = registry.counter("gateway.bytes.out");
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
        counter(requests, "gateway.requests.total", api, result).increment();
    }

    public void response(
            String api,
            String result
    ) {
        counter(responses, "gateway.responses.total", api, result).increment();
    }

    public void recordLatency(
            String api,
            long nanos
    ) {
        Timer timer = latencies.get(api);
        if (timer == null) {
            timer = latencies.computeIfAbsent(api, a -> Timer.builder("gateway.request.latency")
                    .tag("api", a)
                    .publishPercentileHistogram()
                    .minimumExpectedValue(Duration.ofNanos(100_000))
                    .maximumExpectedValue(Duration.ofSeconds(10))
                    .register(registry));
        }
        timer.record(nanos, TimeUnit.NANOSECONDS);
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
