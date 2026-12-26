package io.jonasg.kawa.it;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static org.apache.kafka.clients.consumer.ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG;
import static org.assertj.core.api.Assertions.within;

/// How long a client's requests took, split in a Prometheus scrape into the time spent waiting for Kafka and the
/// time the gateway added.
class RequestLatencySplitIT extends MetricsTestSupport {

    private static final String EMPTY_TOPIC = "latency-split-empty";
    private static final String TOTAL = "kawa_request_duration_seconds";
    private static final String BROKER = "kawa_request_broker_duration_seconds";
    private static final String GATEWAY = "kawa_request_gateway_duration_seconds";

    @Override
    protected boolean adminEnabled() {
        return false;
    }

    @Override
    protected boolean metricsEnabled() {
        return true;
    }

    @Override
    protected List<NewTopic> initialTopics() {
        var topics = new ArrayList<>(super.initialTopics());
        topics.add(new NewTopic(EMPTY_TOPIC, 1, (short) 1));
        return topics;
    }

    @ParameterizedTest
    @ValueSource(strings = {"Produce", "Fetch"})
    void reportsBrokerAndGatewayDurationHistogramsForForwardedRequests(String api) throws Exception {
        // given
        awaitReady();

        // when
        produceAndFetch();

        // then
        eventually(() -> {
            var scrape = scrape();
            for (String meter : List.of(BROKER, GATEWAY)) {
                for (String suffix : List.of("_bucket", "_count", "_sum", "_max")) {
                    assertThat(scrape.has(meter + suffix, "api", api))
                            .withFailMessage(() -> "The scrape has no '" + meter + suffix + "' sample for " + api)
                            .isTrue();
                }
            }
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"Produce", "Fetch"})
    void splitsTheTotalDurationOfForwardedRequestsIntoBrokerAndGatewayDurations(String api) throws Exception {
        // given
        awaitReady();

        // when
        produceAndFetch();

        // then
        eventually(() -> {
            var scrape = scrape();
            double total = scrape.sum(TOTAL + "_count", "api", api);
            double broker = scrape.sum(BROKER + "_count", "api", api);
            double gateway = scrape.sum(GATEWAY + "_count", "api", api);
            assertThat(total)
                    .withFailMessage(() -> "No " + api + " request was timed")
                    .isPositive();
            assertThat(broker)
                    .withFailMessage(() -> api + " broker observations " + broker + " differ from total " + total)
                    .isEqualTo(total);
            assertThat(gateway)
                    .withFailMessage(() -> api + " gateway observations " + gateway + " differ from total " + total)
                    .isEqualTo(total);
            double totalSum = scrape.sum(TOTAL + "_sum", "api", api);
            double brokerSum = scrape.sum(BROKER + "_sum", "api", api);
            double gatewaySum = scrape.sum(GATEWAY + "_sum", "api", api);
            assertThat(brokerSum + gatewaySum)
                    .withFailMessage(() -> api + " broker " + brokerSum + "s plus gateway " + gatewaySum
                                           + "s does not add up to the total " + totalSum + "s")
                    .isCloseTo(totalSum, within(1e-6 * total));
        });
    }

    @Test
    void attributesTheLongPollOfAnEmptyTopicToTheBrokerRatherThanTheGateway() throws Exception {
        // given - a consumer of an empty topic that lets each fetch wait 500 ms for data
        awaitReady();
        Properties props = consumerProps();
        props.put(FETCH_MAX_WAIT_MS_CONFIG, "500");
        try (var consumer = new KafkaConsumer<String, String>(props)) {
            var partition = new TopicPartition(EMPTY_TOPIC, 0);
            consumer.assign(List.of(partition));
            var before = scrape();

            // when
            long deadline = System.nanoTime() + Duration.ofSeconds(4).toNanos();
            while (System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(500));
            }

            // then - means over just these fetches, so neither other requests nor one slow outlier decide
            eventually(() -> {
                var after = scrape();
                double brokerFetches = after.sum(BROKER + "_count", "api", "Fetch") - before.sum(BROKER + "_count", "api", "Fetch");
                double gatewayFetches = after.sum(GATEWAY + "_count", "api", "Fetch") - before.sum(GATEWAY + "_count", "api", "Fetch");
                assertThat(brokerFetches)
                        .withFailMessage(() -> "The long polls have no broker durations, only " + brokerFetches)
                        .isGreaterThanOrEqualTo(3);
                assertThat(gatewayFetches)
                        .withFailMessage(() -> "The long polls have no gateway durations, only " + gatewayFetches)
                        .isGreaterThanOrEqualTo(3);
                double brokerMean = (after.sum(BROKER + "_sum", "api", "Fetch") - before.sum(BROKER + "_sum", "api", "Fetch"))
                                    / brokerFetches;
                double gatewayMean = (after.sum(GATEWAY + "_sum", "api", "Fetch") - before.sum(GATEWAY + "_sum", "api", "Fetch"))
                                     / gatewayFetches;
                assertThat(brokerMean)
                        .withFailMessage(() -> "The long polls spent only " + brokerMean + "s on average at the broker")
                        .isGreaterThanOrEqualTo(0.4);
                assertThat(gatewayMean)
                        .withFailMessage(() -> "The long polls spent " + gatewayMean + "s on average in the gateway")
                        .isLessThan(0.1);
            });
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"ApiVersions", "SaslHandshake", "SaslAuthenticate"})
    void reportsTheWholeDurationOfRequestsTheGatewayAnswersItselfAsGatewayTime(String api) throws Exception {
        // given
        awaitReady();

        // when
        connect();

        // then
        eventually(() -> {
            var scrape = scrape();
            double total = scrape.sum(TOTAL + "_count", "api", api);
            double gateway = scrape.sum(GATEWAY + "_count", "api", api);
            assertThat(total)
                    .withFailMessage(() -> "No " + api + " request has a total duration")
                    .isPositive();
            assertThat(gateway)
                    .withFailMessage(() -> api + " gateway observations " + gateway + " differ from total " + total)
                    .isEqualTo(total);
            double totalSum = scrape.sum(TOTAL + "_sum", "api", api);
            double gatewaySum = scrape.sum(GATEWAY + "_sum", "api", api);
            assertThat(gatewaySum)
                    .withFailMessage(() -> api + " gateway time " + gatewaySum + "s is not the total " + totalSum + "s")
                    .isCloseTo(totalSum, within(1e-6 * total));
            for (String suffix : List.of("_bucket", "_count", "_sum", "_max")) {
                assertThat(scrape.has(BROKER + suffix, "api", api))
                        .withFailMessage(() -> api + " never reaches Kafka but has a '" + BROKER + suffix + "' sample")
                        .isFalse();
            }
        });
    }

    @Test
    void resolvesGatewayDurationsBelowAHundredMicroseconds() throws Exception {
        // given
        awaitReady();

        // when
        connect();

        // then
        eventually(() -> assertThat(scrape().bucketBounds(GATEWAY + "_bucket"))
                .withFailMessage(() -> "The gateway duration histogram has no bucket below 100 microseconds")
                .anyMatch(bound -> bound < 0.0001));
    }

    /// Connects a new client to the gateway, which authenticates it, and waits for an answer.
    private void connect() throws Exception {
        try (var admin = AdminClient.create(saslProps(gatewayBootstrap))) {
            admin.describeCluster().nodes().get();
        }
    }

    /// Produces one record through the gateway and fetches it back, leaving no client polling afterwards.
    private void produceAndFetch() throws Exception {
        gatewayProducer.send(new ProducerRecord<>(TOPIC, "key", "latency-split")).get();
        try (var consumer = new KafkaConsumer<String, String>(consumerProps())) {
            var partition = new TopicPartition(TOPIC, 0);
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            eventually(() -> assertThat(consumer.poll(Duration.ofMillis(500)).count())
                    .withFailMessage(() -> "The consumer fetched nothing from '" + TOPIC + "' through the gateway")
                    .isPositive());
        }
    }

    private static Properties consumerProps() {
        Properties props = saslProps(gatewayBootstrap);
        props.put(KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return props;
    }
}
