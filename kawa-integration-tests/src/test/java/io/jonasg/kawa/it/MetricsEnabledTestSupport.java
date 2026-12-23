package io.jonasg.kawa.it;

import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;

/// What a Prometheus scraper sees on a gateway with `metrics.enabled` on (the default), whichever way the admin
/// port is served. The subclasses decide whether the admin API is enabled.
abstract class MetricsEnabledTestSupport extends MetricsTestSupport {

    private final AtomicInteger sequence = new AtomicInteger();

    @Override
    protected boolean metricsEnabled() {
        return true;
    }

    @Test
    void servesPrometheusTextWithTheGatewayMeters() throws Exception {
        // given - a client that has produced and fetched through the gateway
        awaitReady();
        produceAndFetch();

        // when
        var response = getMetrics("/metrics");

        // then
        assertThat(response).hasStatusCode(200);
        assertThat(response.headers().firstValue("Content-Type").orElse(""))
                .withFailMessage(() -> "Content-Type was not Prometheus text: " + response.headers().map())
                .startsWith("text/plain");
        eventually(() -> {
            var scrape = scrape();
            for (String meter : List.of(
                    "kawa_requests_total",
                    "kawa_responses_total",
                    "kawa_request_duration_seconds_bucket",
                    "kawa_request_duration_seconds_count",
                    "kawa_request_duration_seconds_sum",
                    "kawa_request_duration_seconds_max",
                    "kawa_connections_client_active",
                    "kawa_connections_broker_active",
                    "kawa_client_received_bytes_total",
                    "kawa_client_sent_bytes_total",
                    "jvm_memory_used_bytes")) {
                assertThat(scrape.has(meter))
                        .withFailMessage(() -> "The scrape has no '" + meter + "' meter:\n" + response.body())
                        .isTrue();
            }
        });
    }

    @Test
    void countsProduceAndFetchRequestsBetweenScrapes() throws Exception {
        // given - a first scrape of a ready gateway
        awaitReady();
        var before = scrape();

        // when - a client produces and fetches through the gateway
        produceAndFetch();

        // then - the next scrape counts the requests, their latencies and the bytes that flowed
        eventually(() -> {
            var after = scrape();
            for (String api : List.of("Produce", "Fetch")) {
                assertThat(after.sum("kawa_requests_total", "api", api))
                        .withFailMessage(() -> api + " requests were not counted between the two scrapes")
                        .isGreaterThan(before.sum("kawa_requests_total", "api", api));
                assertThat(after.sum("kawa_request_duration_seconds_count", "api", api))
                        .withFailMessage(() -> api + " latencies were not recorded between the two scrapes")
                        .isGreaterThan(before.sum("kawa_request_duration_seconds_count", "api", api));
            }
            assertThat(after.sum("kawa_client_received_bytes_total"))
                    .withFailMessage(() -> "Bytes received from clients were not counted between the two scrapes")
                    .isGreaterThan(before.sum("kawa_client_received_bytes_total"));
            assertThat(after.sum("kawa_client_sent_bytes_total"))
                    .withFailMessage(() -> "Bytes sent to clients were not counted between the two scrapes")
                    .isGreaterThan(before.sum("kawa_client_sent_bytes_total"));
        });
    }

    @Test
    void answersAScrapeWithoutCredentials() throws Exception {
        // given - a gateway, and a scraper that sends no Authorization header
        awaitReady();

        // when
        var response = getMetrics("/metrics");

        // then
        assertThat(response).hasStatusCode(200);
    }

    /// Produces one record through the gateway and fetches it back.
    private void produceAndFetch() throws Exception {
        String value = "metrics-" + sequence.incrementAndGet();
        gatewayProducer.send(new ProducerRecord<>(TOPIC, "key", value)).get();
        gatewayConsumer.subscribe(List.of(TOPIC));
        eventually(() -> {
            ConsumerRecords<String, String> records = gatewayConsumer.poll(Duration.ofMillis(500));
            assertThat(records.count())
                    .withFailMessage(() -> "The consumer fetched nothing from '" + TOPIC + "' through the gateway")
                    .isGreaterThan(0);
        });
    }
}
