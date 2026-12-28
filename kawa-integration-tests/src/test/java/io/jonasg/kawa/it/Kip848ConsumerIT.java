package io.jonasg.kawa.it;

import io.jonasg.kawa.config.HeaderEqualsFilterConfig;
import io.jonasg.kawa.config.ListenerConfig;
import io.jonasg.kawa.config.VirtualTopicConfig;
import io.jonasg.kawa.server.KafkaGateway;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static org.apache.kafka.clients.CommonClientConfigs.GROUP_ID_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_OFFSET_RESET_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_INSTANCE_ID_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_PROTOCOL_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.LINGER_MS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.MAX_BLOCK_MS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG;
import static org.assertj.core.api.Assertions.catchThrowable;

/// Consumers using the KIP-848 group protocol (`group.protocol=consumer`) through the gateway.
///
/// Every test uses a fresh group and tags its records with a fresh value prefix, since the topics are shared.
class Kip848ConsumerIT extends GatewayTestSupport {

    private static final Duration POLL = Duration.ofMillis(200);

    private static final String PLAIN = "audit";
    private static final String PLAIN_RESTARTED = "clicks";
    private static final String VIRTUAL = "payments";
    private static final String VIRTUAL_PHYSICAL = "payments-v2";
    private static final String FILTERED = "invoices-acme";
    private static final String FILTERED_PHYSICAL = "invoices-v2";
    private static final String PARTITIONED = "shipments";
    private static final String PARTITIONED_PHYSICAL = "shipments-v2";
    private static final String RESTARTED = "returns";
    private static final String RESTARTED_PHYSICAL = "returns-v2";
    private static final String ALIAS_A = "ledger-a";
    private static final String ALIAS_B = "ledger-b";
    private static final String ALIASED_PHYSICAL = "ledger-v2";

    @Override
    protected Map<String, String> virtualTopics() {
        return Map.of(VIRTUAL, VIRTUAL_PHYSICAL,
                PARTITIONED, PARTITIONED_PHYSICAL,
                RESTARTED, RESTARTED_PHYSICAL,
                ALIAS_A, ALIASED_PHYSICAL,
                ALIAS_B, ALIASED_PHYSICAL);
    }

    @Override
    protected Map<String, VirtualTopicConfig> filteredVirtualTopics() {
        return Map.of(FILTERED, new VirtualTopicConfig(FILTERED_PHYSICAL, new HeaderEqualsFilterConfig("tenant", "acme")));
    }

    @Override
    protected List<NewTopic> initialTopics() {
        return List.of(new NewTopic(PLAIN, 1, (short) 1),
                new NewTopic(PLAIN_RESTARTED, 2, (short) 1),
                new NewTopic(VIRTUAL_PHYSICAL, 1, (short) 1),
                new NewTopic(FILTERED_PHYSICAL, 1, (short) 1),
                new NewTopic(PARTITIONED_PHYSICAL, 2, (short) 1),
                new NewTopic(RESTARTED_PHYSICAL, 2, (short) 1),
                new NewTopic(ALIASED_PHYSICAL, 1, (short) 1));
    }

    @Test
    void receivesTheRecordsOfAPlainTopic() throws Exception {
        // given
        List<String> sent = produce(PLAIN, 3);

        try (var consumer = kip848Consumer(freshGroup())) {
            // when
            consumer.subscribe(List.of(PLAIN));

            // then
            awaitValues(consumer, PLAIN, sent);
        }
    }

    @Test
    void receivesOnlyTheMatchingRecordsOfAFilteredVirtualTopicUnderItsVirtualName() throws Exception {
        // given: the last record matches, so reading it means the dropped ones were passed
        String prefix = UUID.randomUUID().toString();
        send(FILTERED_PHYSICAL, 0, prefix + "-globex-1", "globex");
        send(FILTERED_PHYSICAL, 0, prefix + "-acme-1", "acme");
        send(FILTERED_PHYSICAL, 0, prefix + "-globex-2", "globex");
        send(FILTERED_PHYSICAL, 0, prefix + "-acme-2", "acme");

        try (var consumer = kip848Consumer(freshGroup())) {
            List<ConsumerRecord<String, String>> received = new ArrayList<>();

            // when
            consumer.subscribe(List.of(FILTERED));

            // then
            eventually(() -> {
                consumer.poll(POLL).forEach(received::add);
                assertThat(received)
                        .withFailMessage(() -> "The last matching record of '" + FILTERED + "' was not received: " + received)
                        .extracting(ConsumerRecord::value)
                        .contains(prefix + "-acme-2");
            });
            assertThat(received)
                    .filteredOn(record -> record.value().startsWith(prefix))
                    .withFailMessage(() -> "'" + FILTERED + "' did not deliver exactly the records of tenant acme: " + received)
                    .extracting(ConsumerRecord::value)
                    .containsExactly(prefix + "-acme-1", prefix + "-acme-2");
            assertThat(received)
                    .withFailMessage(() -> "Records were not delivered under the virtual name '" + FILTERED + "': " + received)
                    .extracting(ConsumerRecord::topic)
                    .containsOnly(FILTERED);
        }
    }

    @Test
    void resumesFromTheCommittedOffsetOfAPlainTopic() throws Exception {
        assertResumesFromTheCommittedOffset(PLAIN);
    }

    @Test
    void resumesFromTheCommittedOffsetOfAVirtualTopic() throws Exception {
        assertResumesFromTheCommittedOffset(VIRTUAL);
    }

    @Test
    void sharesThePartitionsOfAVirtualTopicWithASecondMember() {
        // given
        String group = freshGroup();

        try (var first = kip848Consumer(group)) {
            first.subscribe(List.of(PARTITIONED));
            eventually(() -> {
                first.poll(POLL);
                assertThat(first.assignment())
                        .withFailMessage(() -> "The first member was not assigned both partitions: " + first.assignment())
                        .hasSize(2);
            });

            try (var second = kip848Consumer(group)) {
                // when
                second.subscribe(List.of(PARTITIONED));

                // then
                awaitSharedPartitions(PARTITIONED, first, second);
            }
        }
    }

    @Test
    void failsASubscriptionToTwoVirtualTopicsOfOnePhysicalTopicNamingBoth() {
        assertSubscriptionFailsNaming(ALIAS_A, ALIAS_B);
    }

    @Test
    void failsASubscriptionToAVirtualTopicAndItsPhysicalTopicNamingBoth() {
        assertSubscriptionFailsNaming(ALIAS_A, ALIASED_PHYSICAL);
    }

    /// Regression guard: expected to pass before KIP-848 support.
    @Test
    void producesToAVirtualTopicAndItsPhysicalTopicWithOneProducer() throws Exception {
        // given
        Properties props = saslProps(gatewayBootstrap);
        props.put(KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(MAX_BLOCK_MS_CONFIG, 10_000);
        props.put(LINGER_MS_CONFIG, 0);
        props.put(REQUEST_TIMEOUT_MS_CONFIG, 5_000);
        props.put(DELIVERY_TIMEOUT_MS_CONFIG, 10_000);

        try (var producer = new KafkaProducer<String, String>(props)) {
            // when
            var virtual = producer.send(new ProducerRecord<>(ALIAS_A, "key", "value")).get();
            var physical = producer.send(new ProducerRecord<>(ALIASED_PHYSICAL, "key", "value")).get();

            // then
            assertThat(List.of(virtual.topic(), physical.topic()))
                    .withFailMessage(() -> "The sends were not acknowledged under the names used")
                    .containsExactly(ALIAS_A, ALIASED_PHYSICAL);
        }
    }

    /// Regression guard: expected to pass before KIP-848 support. It stops at the assignment: reading a virtual
    /// topic and its physical topic at once is not supported, by design.
    @Test
    void assignsBothNamesToAClassicConsumerSubscribedToAVirtualTopicAndItsPhysicalTopic() {
        try (var consumer = consumer(freshGroup(), "classic")) {
            // when
            consumer.subscribe(List.of(ALIAS_A, ALIASED_PHYSICAL));

            // then
            eventually(() -> {
                consumer.poll(POLL);
                assertThat(consumer.assignment())
                        .withFailMessage(() -> "The classic consumer was not assigned both names: " + consumer.assignment())
                        .containsExactlyInAnyOrder(new TopicPartition(ALIAS_A, 0), new TopicPartition(ALIASED_PHYSICAL, 0));
            });
        }
    }

    @Test
    void keepsConsumingAndRebalancingOnAVirtualTopicAfterTheGatewayRestarts() throws Exception {
        assertKeepsConsumingAndRebalancingAfterRestart(RESTARTED, kip848Consumer(freshGroup()));
    }

    @Test
    void keepsAStaticMemberOfAVirtualTopicConsumingAndRebalancingAfterTheGatewayRestarts() throws Exception {
        Properties props = consumerProps(freshGroup(), "consumer");
        props.put(GROUP_INSTANCE_ID_CONFIG, "instance-" + UUID.randomUUID());
        assertKeepsConsumingAndRebalancingAfterRestart(RESTARTED, new KafkaConsumer<>(props));
    }

    @Test
    void keepsConsumingAndRebalancingOnAPlainTopicAfterTheGatewayRestarts() throws Exception {
        assertKeepsConsumingAndRebalancingAfterRestart(PLAIN_RESTARTED, kip848Consumer(freshGroup()));
    }

    /// `member` consumes the two-partition `topic`, the gateway is replaced, and a second member joins its group.
    /// Closes `member`.
    private void assertKeepsConsumingAndRebalancingAfterRestart(String topic, KafkaConsumer<String, String> member) throws Exception {
        try (var first = member) {
            // given
            first.subscribe(List.of(topic));
            awaitValues(first, topic, produce(topic, 1));

            // when
            restartGateway();

            // then: a second member only gets partitions once the first one takes part in the group again
            try (var second = kip848Consumer(first.groupMetadata().groupId())) {
                second.subscribe(List.of(topic));
                awaitSharedPartitions(topic, first, second);

                String prefix = UUID.randomUUID().toString();
                send(topic, 0, prefix + "-0", "acme");
                send(topic, 1, prefix + "-1", "acme");
                Set<String> received = new HashSet<>();
                eventually(() -> {
                    first.poll(POLL).forEach(record -> received.add(record.value()));
                    second.poll(POLL).forEach(record -> received.add(record.value()));
                    assertThat(received)
                            .withFailMessage(() -> "Records produced to '" + topic + "' after the gateway restart were not received: " + received)
                            .contains(prefix + "-0", prefix + "-1");
                });
                first.commitSync();
            }
        }
    }

    private void assertResumesFromTheCommittedOffset(String topic) throws Exception {
        // given: a consumer that read up to the end of the topic and committed
        String group = freshGroup();
        List<String> before = produce(topic, 3);
        try (var consumer = kip848Consumer(group)) {
            consumer.subscribe(List.of(topic));
            awaitValues(consumer, topic, before);

            // when
            consumer.commitSync();
        }
        List<String> after = produce(topic, 2);

        // then
        try (var restarted = kip848Consumer(group)) {
            restarted.subscribe(List.of(topic));
            List<String> received = new ArrayList<>();
            eventually(() -> {
                restarted.poll(POLL).forEach(record -> received.add(record.value()));
                assertThat(received)
                        .withFailMessage(() -> "The records produced after the commit on '" + topic + "' were not received: " + received)
                        .containsAll(after);
            });
            assertThat(received)
                    .withFailMessage(() -> "The restarted consumer did not resume from the committed offset of '" + topic + "': " + received)
                    .containsExactlyElementsOf(after);
        }
    }

    private void assertSubscriptionFailsNaming(String one, String other) {
        try (var consumer = kip848Consumer(freshGroup())) {
            // when
            consumer.subscribe(List.of(one, other));
            Throwable thrown = catchThrowable(() -> {
                long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                while (System.nanoTime() < deadline) {
                    consumer.poll(POLL);
                }
            });

            // then
            assertThat(thrown)
                    .withFailMessage(() -> "poll did not fail for a subscription to '" + one + "' and '" + other + "'")
                    .isNotNull();
            assertThat(thrown)
                    .withFailMessage(() -> "The failure did not name both '" + one + "' and '" + other + "': " + thrown)
                    .hasMessageContaining(one)
                    .hasMessageContaining(other);
        }
    }

    private static void awaitValues(KafkaConsumer<String, String> consumer, String topic, List<String> expected) {
        List<String> received = new ArrayList<>();
        eventually(() -> {
            consumer.poll(POLL).forEach(record -> received.add(record.value()));
            assertThat(received)
                    .withFailMessage(() -> "The records " + expected + " of '" + topic + "' were not received: " + received)
                    .containsAll(expected);
        });
    }

    private static void awaitSharedPartitions(String topic, KafkaConsumer<String, String> first, KafkaConsumer<String, String> second) {
        eventually(() -> {
            first.poll(POLL);
            second.poll(POLL);
            var assigned = new ArrayList<>(first.assignment());
            assigned.addAll(second.assignment());
            assertThat(first.assignment().size() == 1 && second.assignment().size() == 1)
                    .withFailMessage(() -> "The members did not each get a partition: " + first.assignment() + " and " + second.assignment())
                    .isTrue();
            assertThat(assigned)
                    .withFailMessage(() -> "The members did not cover both partitions of '" + topic + "': " + assigned)
                    .containsExactlyInAnyOrder(new TopicPartition(topic, 0), new TopicPartition(topic, 1));
        });
    }

    /// Replaces the gateway with a new one on the same port, which has none of the old one's in-memory state.
    private void restartGateway() {
        int port = gateway.boundPort();
        gateway.stop();
        // the old listener closes asynchronously, so the port may take a moment to free up
        Awaitility.await()
                .atMost(Duration.ofSeconds(30))
                .pollInterval(Duration.ofMillis(500))
                .ignoreExceptions()
                .until(() -> {
                    var replacement = new KafkaGateway(bootstrapConfig(new ListenerConfig("127.0.0.1", port)));
                    replacement.start();
                    gateway = replacement;
                    return true;
                });
    }

    /// Sends `count` records to partition 0 of `topic` through the gateway and returns their values.
    private static List<String> produce(String topic, int count) throws Exception {
        String prefix = UUID.randomUUID().toString();
        List<String> values = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            values.add(prefix + "-" + i);
            send(topic, 0, values.getLast(), "acme");
        }
        return values;
    }

    private static void send(String topic, int partition, String value, String tenant) throws Exception {
        var header = new RecordHeader("tenant", tenant.getBytes(StandardCharsets.UTF_8));
        gatewayProducer.send(new ProducerRecord<>(topic, partition, "key", value, List.of(header))).get();
    }

    private static KafkaConsumer<String, String> kip848Consumer(String group) {
        return consumer(group, "consumer");
    }

    private static KafkaConsumer<String, String> consumer(String group, String protocol) {
        return new KafkaConsumer<>(consumerProps(group, protocol));
    }

    private static Properties consumerProps(String group, String protocol) {
        Properties props = saslProps(gatewayBootstrap);
        props.put(GROUP_ID_CONFIG, group);
        props.put(GROUP_PROTOCOL_CONFIG, protocol);
        props.put(AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(DEFAULT_API_TIMEOUT_MS_CONFIG, 10_000);
        props.put(KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return props;
    }

    private static String freshGroup() {
        return "kip848-it-" + UUID.randomUUID();
    }
}
