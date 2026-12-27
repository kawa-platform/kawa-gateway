package io.jonasg.kawa.it;

import io.jonasg.kawa.config.ModuleConfig;
import io.jonasg.kawa.config.ModuleId;
import io.jonasg.kawa.dataflows.FlowEdge;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static org.apache.kafka.clients.CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_OFFSET_RESET_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_ID_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_PROTOCOL_CONFIG;
import static org.assertj.core.api.Assertions.tuple;

/// The consumer group behind each read edge of real Kafka consumers. Every test uses its own topics and
/// `client.id`, as the gateway and its counts are shared by the class.
class DataFlowsGroupsIT extends GatewayTestSupport {

    @Override
    protected List<ModuleConfig> modules() {
        return List.of(new ModuleConfig(ModuleId.DATA_FLOWS, true));
    }

    @Override
    protected List<NewTopic> initialTopics() {
        return List.of("classic", "new-protocol", "orders", "unnamed", "assigned").stream()
                .map(name -> new NewTopic(name, 1, (short) 1))
                .toList();
    }

    @Test
    void namesTheGroupOfAClassicConsumer() throws Exception {
        // given
        produceToBroker("classic", 5);

        // when
        try (var consumer = subscribed("classic-svc", "analytics", "classic", Map.of(GROUP_PROTOCOL_CONFIG, "classic"))) {
            poll(consumer, 5);
        }

        // then
        eventually(() -> assertThat(edges("classic-svc")).singleElement().satisfies(edge -> {
            assertThat(edge.topic()).isEqualTo("classic");
            assertThat(edge.group()).isEqualTo("analytics");
        }));
    }

    @Test
    @Disabled("KIP-848 consumers cannot consume through the gateway yet: kawa-gateway#222")
    void namesTheGroupOfAConsumerOnTheNewProtocol() throws Exception {
        // given
        produceToBroker("new-protocol", 5);

        // when
        try (var consumer = subscribed("kip848-svc", "analytics-848", "new-protocol", Map.of(GROUP_PROTOCOL_CONFIG, "consumer"))) {
            poll(consumer, 5);
        }

        // then
        eventually(() -> assertThat(edges("kip848-svc")).singleElement().satisfies(edge -> {
            assertThat(edge.topic()).isEqualTo("new-protocol");
            assertThat(edge.group()).isEqualTo("analytics-848");
        }));
    }

    @Test
    void namesEachGroupAnApplicationReadsUnder() throws Exception {
        // given
        produceToBroker("orders", 3);

        // when: two instances of one application, each with its own client id
        try (var live = subscribed("analytics-svc-1", "analytics", "orders", Map.of());
             var replay = subscribed("analytics-svc-2", "analytics-replay", "orders", Map.of())) {
            poll(live, 3);
            poll(replay, 3);
        }

        // then
        eventually(() -> assertThat(edges("analytics-svc"))
                .extracting(FlowEdge::topic, FlowEdge::group)
                .containsExactlyInAnyOrder(
                        tuple("orders", "analytics"),
                        tuple("orders", "analytics-replay")));
    }

    @Test
    void namesAConsumerWithoutAClientIdAfterItsGroup() throws Exception {
        // given
        produceToBroker("unnamed", 5);

        // when: the client picks its default client id, consumer-analytics-<n>
        try (var consumer = subscribed(null, "analytics", "unnamed", Map.of())) {
            poll(consumer, 5);
        }

        // then
        eventually(() -> assertThat(edges("analytics")).singleElement().satisfies(edge -> {
            assertThat(edge.topic()).isEqualTo("unnamed");
            assertThat(edge.group()).isEqualTo("analytics");
        }));
    }

    @Test
    void namesNoGroupForAConsumerWithoutOne() throws Exception {
        // given
        produceToBroker("assigned", 5);

        // when
        try (var consumer = new KafkaConsumer<String, String>(consumerProps("assign-svc", Map.of()))) {
            var partition = new TopicPartition("assigned", 0);
            consumer.assign(List.of(partition));
            consumer.seek(partition, 0);
            poll(consumer, 5);
        }

        // then
        eventually(() -> assertThat(edges("assign-svc")).singleElement().satisfies(edge -> {
            assertThat(edge.group()).isNull();
        }));
    }

    private static List<FlowEdge> edges(String application) {
        return gateway.flowCapture().snapshot().stream()
                .filter(edge -> application.equals(edge.application()))
                .toList();
    }

    private static Properties consumerProps(@Nullable String clientId, Map<String, String> overrides) {
        var props = saslProps(gatewayBootstrap);
        if (clientId != null) {
            props.put("client.id", clientId);
        }
        props.put("key.deserializer", StringDeserializer.class);
        props.put("value.deserializer", StringDeserializer.class);
        props.putAll(overrides);
        return props;
    }

    private static KafkaConsumer<String, String> subscribed(
            @Nullable String clientId, String group, String topic, Map<String, String> overrides) {
        var props = consumerProps(clientId, overrides);
        props.put(GROUP_ID_CONFIG, group);
        props.put(AUTO_OFFSET_RESET_CONFIG, "earliest");
        var consumer = new KafkaConsumer<String, String>(props);
        consumer.subscribe(List.of(topic));
        return consumer;
    }

    private static void poll(KafkaConsumer<String, String> consumer, int count) {
        int received = 0;
        var deadline = Instant.now().plusSeconds(60);
        while (received < count && Instant.now().isBefore(deadline)) {
            received += consumer.poll(Duration.ofMillis(200)).count();
        }
        assertThat(received).withFailMessage("the consumer did not receive %d records", count).isEqualTo(count);
    }

    private static void produceToBroker(String topic, int count) throws Exception {
        try (var producer = new KafkaProducer<String, String>(Map.of(
                BOOTSTRAP_SERVERS_CONFIG, brokerBootstrap,
                "key.serializer", StringSerializer.class.getName(),
                "value.serializer", StringSerializer.class.getName()))) {
            for (int i = 0; i < count; i++) {
                producer.send(new ProducerRecord<>(topic, "value-" + i)).get(30, TimeUnit.SECONDS);
            }
        }
    }
}
