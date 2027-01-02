package io.jonasg.kawa.it;

import io.jonasg.kawa.config.HeaderEqualsFilterConfig;
import io.jonasg.kawa.config.ListenerConfig;
import io.jonasg.kawa.config.VirtualTopicConfig;
import io.jonasg.kawa.server.KafkaGateway;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.GroupProtocol;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.SubscriptionPattern;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static org.apache.kafka.clients.CommonClientConfigs.GROUP_ID_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_OFFSET_RESET_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_INSTANCE_ID_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_PROTOCOL_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG;
import static org.assertj.core.api.Assertions.catchThrowable;

/// Consumers of both group protocols through the gateway: classic and KIP-848 (`group.protocol=consumer`).
///
/// Every test uses a fresh group and tags its records with a fresh value prefix, since the topics are shared.
class ConsumerGroupProtocolIT extends GatewayTestSupport {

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

    @Nested
    class BothProtocols {

        @ParameterizedTest
        @EnumSource(GroupProtocol.class)
        void receivesTheRecordsOfAPlainTopic(GroupProtocol protocol) throws Exception {
            // given
            List<String> sent = produce(PLAIN, 3);

            try (var consumer = consumer(freshGroup(), protocol)) {
                // when
                consumer.subscribe(List.of(PLAIN));

                // then
                awaitValues(protocol, consumer, PLAIN, sent);
            }
        }

        @ParameterizedTest
        @EnumSource(GroupProtocol.class)
        void receivesOnlyTheMatchingRecordsOfAFilteredVirtualTopicUnderItsVirtualName(GroupProtocol protocol) throws Exception {
            // given: the last record matches, so reading it means the dropped ones were passed
            String prefix = UUID.randomUUID().toString();
            send(FILTERED_PHYSICAL, 0, prefix + "-globex-1", "globex");
            send(FILTERED_PHYSICAL, 0, prefix + "-acme-1", "acme");
            send(FILTERED_PHYSICAL, 0, prefix + "-globex-2", "globex");
            send(FILTERED_PHYSICAL, 0, prefix + "-acme-2", "acme");

            try (var consumer = consumer(freshGroup(), protocol)) {
                List<ConsumerRecord<String, String>> received = new ArrayList<>();

                // when
                consumer.subscribe(List.of(FILTERED));

                // then
                eventually(() -> {
                    consumer.poll(POLL).forEach(received::add);
                    assertThat(received)
                            .withFailMessage(() -> protocol + ": The last matching record of '" + FILTERED + "' was not received: " + received)
                            .extracting(ConsumerRecord::value)
                            .contains(prefix + "-acme-2");
                });
                assertThat(received)
                        .filteredOn(record -> record.value().startsWith(prefix))
                        .withFailMessage(() -> protocol + ": '" + FILTERED + "' did not deliver exactly the records of tenant acme: " + received)
                        .extracting(ConsumerRecord::value)
                        .containsExactly(prefix + "-acme-1", prefix + "-acme-2");
                assertThat(received)
                        .withFailMessage(() -> protocol + ": Records were not delivered under the virtual name '" + FILTERED + "': " + received)
                        .extracting(ConsumerRecord::topic)
                        .containsOnly(FILTERED);
            }
        }

        @ParameterizedTest
        @EnumSource(GroupProtocol.class)
        void resumesFromTheCommittedOffsetOfAPlainTopic(GroupProtocol protocol) throws Exception {
            assertResumesFromTheCommittedOffset(protocol, PLAIN);
        }

        @ParameterizedTest
        @EnumSource(GroupProtocol.class)
        void resumesFromTheCommittedOffsetOfAVirtualTopic(GroupProtocol protocol) throws Exception {
            assertResumesFromTheCommittedOffset(protocol, VIRTUAL);
        }

        @ParameterizedTest
        @EnumSource(GroupProtocol.class)
        void receivesTheRecordsOfAVirtualTopicMatchedByAJavaPattern(GroupProtocol protocol) throws Exception {
            // given
            String value = UUID.randomUUID().toString();
            send(FILTERED_PHYSICAL, 0, value, "acme");

            try (var consumer = consumer(freshGroup(), protocol)) {
                // when
                consumer.subscribe(Pattern.compile("invoices-ac.*"));

                // then
                awaitValues(protocol, consumer, FILTERED, List.of(value));
                assertThat(consumer.assignment())
                        .withFailMessage(() -> protocol + ": The pattern did not assign '" + FILTERED + "' only: " + consumer.assignment())
                        .containsExactly(new TopicPartition(FILTERED, 0));
            }
        }

        @ParameterizedTest
        @EnumSource(GroupProtocol.class)
        void sharesThePartitionsOfAVirtualTopicWithASecondMember(GroupProtocol protocol) {
            // given
            String group = freshGroup();

            try (var first = consumer(group, protocol)) {
                first.subscribe(List.of(PARTITIONED));
                eventually(() -> {
                    first.poll(POLL);
                    assertThat(first.assignment())
                            .withFailMessage(() -> protocol + ": The first member was not assigned both partitions: " + first.assignment())
                            .hasSize(2);
                });

                try (var second = consumer(group, protocol)) {
                    // when
                    second.subscribe(List.of(PARTITIONED));

                    // then
                    awaitSharedPartitions(protocol, PARTITIONED, first, second);
                }
            }
        }
    }

    @Nested
    class Kip848Protocol {

        @Test
        void failsASubscriptionToTwoVirtualTopicsOfOnePhysicalTopicNamingBoth() {
            assertSubscriptionFailsNaming(ALIAS_A, ALIAS_B);
        }

        @Test
        void failsASubscriptionToAVirtualTopicAndItsPhysicalTopicNamingBoth() {
            assertSubscriptionFailsNaming(ALIAS_A, ALIASED_PHYSICAL);
        }

        /// The patterns match a virtual topic, a physical topic behind one, a plain topic and nothing.
        @ParameterizedTest
        @ValueSource(strings = {"invoices-ac.*", "invoices-v.*", "aud.*", "no-such-topic-.*"})
        void failsASubscriptionPatternSayingWhatToUseInstead(String regex) {
            try (var consumer = consumer(freshGroup(), GroupProtocol.CONSUMER)) {
                // when: a refusal that is retried would not surface within this time
                consumer.subscribe(new SubscriptionPattern(regex));
                Throwable thrown = catchThrowable(() -> pollFor(consumer, Duration.ofSeconds(10)));

                // then
                assertThat(thrown)
                        .withFailMessage(() -> "poll did not fail with an explanation for SubscriptionPattern '" + regex + "': " + thrown)
                        .isInstanceOf(InvalidRequestException.class)
                        .hasMessageContaining("not supported")
                        .hasMessageContaining("name")
                        .hasMessageContaining("java.util.regex.Pattern");
            }
        }

        // The restart tests use only this protocol, the one the gateway keeps member state for.
        @Test
        void keepsConsumingAndRebalancingOnAVirtualTopicAfterTheGatewayRestarts() throws Exception {
            assertKeepsConsumingAndRebalancingAfterRestart(RESTARTED, consumer(freshGroup(), GroupProtocol.CONSUMER));
        }

        @Test
        void keepsAStaticMemberOfAVirtualTopicConsumingAndRebalancingAfterTheGatewayRestarts() throws Exception {
            Properties props = consumerProps(freshGroup(), GroupProtocol.CONSUMER);
            props.put(GROUP_INSTANCE_ID_CONFIG, "instance-" + UUID.randomUUID());
            assertKeepsConsumingAndRebalancingAfterRestart(RESTARTED, new KafkaConsumer<>(props));
        }

        @Test
        void keepsConsumingAndRebalancingOnAPlainTopicAfterTheGatewayRestarts() throws Exception {
            assertKeepsConsumingAndRebalancingAfterRestart(PLAIN_RESTARTED, consumer(freshGroup(), GroupProtocol.CONSUMER));
        }
    }

    @Nested
    class ClassicProtocol {

        /// It stops at the assignment: reading a virtual topic and its physical topic at once is not supported, by design.
        @Test
        void assignsBothNamesToAClassicConsumerSubscribedToAVirtualTopicAndItsPhysicalTopic() {
            try (var consumer = consumer(freshGroup(), GroupProtocol.CLASSIC)) {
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
        void failsASubscriptionToTwoVirtualTopicsOfOnePhysicalTopicAsAnInvalidRequest() {
            try (var consumer = consumer(freshGroup(), GroupProtocol.CLASSIC)) {
                // when
                consumer.subscribe(List.of(ALIAS_A, ALIAS_B));
                Throwable thrown = catchThrowable(() -> pollFor(consumer, Duration.ofSeconds(30)));

                // then: JoinGroup carries no message, so the client only reports the text of the error code
                assertThat(thrown)
                        .withFailMessage(() -> "poll did not fail with INVALID_REQUEST for a subscription to '" + ALIAS_A + "' and '"
                                + ALIAS_B + "': " + thrown)
                        .isInstanceOf(KafkaException.class)
                        .hasMessageContaining(Errors.INVALID_REQUEST.message());
            }
        }
    }

    /// `member` consumes the two-partition `topic`, the gateway is replaced, and a second member joins its group.
    /// Closes `member`.
    private void assertKeepsConsumingAndRebalancingAfterRestart(String topic, KafkaConsumer<String, String> member) throws Exception {
        try (var first = member) {
            // given
            first.subscribe(List.of(topic));
            awaitValues(GroupProtocol.CONSUMER, first, topic, produce(topic, 1));

            // when
            restartGateway();

            // then: a second member only gets partitions once the first one takes part in the group again
            try (var second = consumer(first.groupMetadata().groupId(), GroupProtocol.CONSUMER)) {
                second.subscribe(List.of(topic));
                awaitSharedPartitions(GroupProtocol.CONSUMER, topic, first, second);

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

    private void assertResumesFromTheCommittedOffset(GroupProtocol protocol, String topic) throws Exception {
        // given: a consumer that read up to the end of the topic and committed
        String group = freshGroup();
        List<String> before = produce(topic, 3);
        try (var consumer = consumer(group, protocol)) {
            consumer.subscribe(List.of(topic));
            awaitValues(protocol, consumer, topic, before);

            // when
            consumer.commitSync();
        }
        List<String> after = produce(topic, 2);

        // then
        try (var restarted = consumer(group, protocol)) {
            restarted.subscribe(List.of(topic));
            List<String> received = new ArrayList<>();
            eventually(() -> {
                restarted.poll(POLL).forEach(record -> received.add(record.value()));
                assertThat(received)
                        .withFailMessage(() -> protocol + ": The records produced after the commit on '" + topic + "' were not received: " + received)
                        .containsAll(after);
            });
            assertThat(received)
                    .withFailMessage(() -> protocol + ": The restarted consumer did not resume from the committed offset of '" + topic + "': " + received)
                    .containsExactlyElementsOf(after);
        }
    }

    private void assertSubscriptionFailsNaming(String one, String other) {
        try (var consumer = consumer(freshGroup(), GroupProtocol.CONSUMER)) {
            // when
            consumer.subscribe(List.of(one, other));
            Throwable thrown = catchThrowable(() -> pollFor(consumer, Duration.ofSeconds(30)));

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

    private static void pollFor(KafkaConsumer<String, String> consumer, Duration duration) {
        long deadline = System.nanoTime() + duration.toNanos();
        while (System.nanoTime() < deadline) {
            consumer.poll(POLL);
        }
    }

    private static void awaitValues(GroupProtocol protocol, KafkaConsumer<String, String> consumer, String topic, List<String> expected) {
        List<String> received = new ArrayList<>();
        eventually(() -> {
            consumer.poll(POLL).forEach(record -> received.add(record.value()));
            assertThat(received)
                    .withFailMessage(() -> protocol + ": The records " + expected + " of '" + topic + "' were not received: " + received)
                    .containsAll(expected);
        });
    }

    private static void awaitSharedPartitions(
            GroupProtocol protocol, String topic, KafkaConsumer<String, String> first, KafkaConsumer<String, String> second) {
        eventually(() -> {
            first.poll(POLL);
            second.poll(POLL);
            var assigned = new ArrayList<>(first.assignment());
            assigned.addAll(second.assignment());
            assertThat(first.assignment().size() == 1 && second.assignment().size() == 1)
                    .withFailMessage(() -> protocol + ": The members did not each get a partition: " + first.assignment()
                            + " and " + second.assignment())
                    .isTrue();
            assertThat(assigned)
                    .withFailMessage(() -> protocol + ": The members did not cover both partitions of '" + topic + "': " + assigned)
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

    private static KafkaConsumer<String, String> consumer(String group, GroupProtocol protocol) {
        return new KafkaConsumer<>(consumerProps(group, protocol));
    }

    private static Properties consumerProps(String group, GroupProtocol protocol) {
        Properties props = saslProps(gatewayBootstrap);
        props.put(GROUP_ID_CONFIG, group);
        props.put(GROUP_PROTOCOL_CONFIG, protocol.name());
        props.put(AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(DEFAULT_API_TIMEOUT_MS_CONFIG, 10_000);
        props.put(KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return props;
    }

    private static String freshGroup() {
        return "consumer-protocol-it-" + UUID.randomUUID();
    }
}
