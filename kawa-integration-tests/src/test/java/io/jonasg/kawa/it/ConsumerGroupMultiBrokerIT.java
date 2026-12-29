package io.jonasg.kawa.it;

import io.jonasg.kawa.config.AclConfig;
import io.jonasg.kawa.config.AdminAuthConfig;
import io.jonasg.kawa.config.AdminConfig;
import io.jonasg.kawa.config.AdvertisedListener;
import io.jonasg.kawa.config.BootstrapConfig;
import io.jonasg.kawa.config.AuthConfig;
import io.jonasg.kawa.config.ClientConfig;
import io.jonasg.kawa.config.ClusterConfig;
import io.jonasg.kawa.config.DynamicConfig;
import io.jonasg.kawa.config.GroupConfig;
import io.jonasg.kawa.config.HashedPassword;
import io.jonasg.kawa.config.ListenerConfig;
import io.jonasg.kawa.config.Mechanism;
import io.jonasg.kawa.config.RbacConfig;
import io.jonasg.kawa.config.ResourceConfig;
import io.jonasg.kawa.config.RoleConfig;
import io.jonasg.kawa.server.KafkaGateway;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.GroupProtocol;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Utils;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.kafka.clients.CommonClientConfigs.SECURITY_PROTOCOL_CONFIG;
import static org.assertj.core.api.Assertions.assertThat;

/// Consumer groups and transactions through the gateway in front of a three-broker cluster, with
/// group and transactional ids whose coordinator is not the lowest broker id: every group- and
/// transaction-coordinator request must reach that coordinator, or the broker answers
/// NOT_COORDINATOR and the group never stabilises (issue #55). A single-broker cluster cannot show
/// this, since its only broker coordinates everything.
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ConsumerGroupMultiBrokerIT {

    private static final String CONFIG_TOPIC = "__kawa";
    private static final String TOPIC = "orders";
    private static final int PARTITIONS = 6;
    private static final String CLIENT = "client";
    private static final String CLIENT_PASSWORD = "client-secret";

    private final MultiBrokerKafkaCluster cluster = new MultiBrokerKafkaCluster(3);
    private AdminClient brokerAdmin;
    private KafkaGateway gateway;
    private String gatewayBootstrap;

    @BeforeAll
    void setUp() throws Exception {
        cluster.start();
        brokerAdmin = AdminClient.create(Map.of("bootstrap.servers", cluster.bootstrapServers()));
        brokerAdmin.createTopics(List.of(
                new NewTopic(CONFIG_TOPIC, 1, (short) 1).configs(Map.of("cleanup.policy", "compact")),
                new NewTopic(TOPIC, PARTITIONS, (short) 1))).all().get(30, TimeUnit.SECONDS);
        createCoordinatorTopics();
        writeConfigSnapshot();

        gateway = new KafkaGateway(new BootstrapConfig(
                List.of(new ListenerConfig("127.0.0.1", 0)),
                Map.of("default", new ClusterConfig(List.of(cluster.bootstrapServers().split(",")))),
                new AdvertisedListener(1, "localhost", 0),
                null,
                new AdminConfig(true, "127.0.0.1", 0, null, AdminAuthConfig.none()),
                CONFIG_TOPIC));
        gateway.start();
        gatewayBootstrap = "localhost:" + gateway.boundPort();
    }

    @AfterAll
    void tearDown() {
        if (gateway != null) {
            gateway.stop();
        }
        if (brokerAdmin != null) {
            brokerAdmin.close();
        }
        cluster.close();
    }

    @ParameterizedTest
    @EnumSource(GroupProtocol.class)
    void rebalancesAndCommitsAConsumerGroupCoordinatedByAnotherBroker(GroupProtocol protocol) throws Exception {
        // given
        String group = groupNotCoordinatedByTheLowestBroker("orders-readers-" + protocol.name().toLowerCase(Locale.ROOT));
        produce(PARTITIONS);
        Map<TopicPartition, Long> ends = endOffsets();

        try (var first = consumer(group, protocol); var second = consumer(group, protocol)) {
            first.subscribe(List.of(TOPIC));
            second.subscribe(List.of(TOPIC));

            // when - both members poll until the group has rebalanced over them, together own every
            // partition, have read it to its end and committed; a commit made while the group is
            // still settling is retried
            Awaitility.await(protocol + ": group '" + group + "' to rebalance over both members, read every partition and commit")
                    .atMost(Duration.ofSeconds(60))
                    .until(() -> {
                        first.poll(Duration.ofMillis(200));
                        second.poll(Duration.ofMillis(200));
                        return !first.assignment().isEmpty() && !second.assignment().isEmpty()
                                && first.assignment().size() + second.assignment().size() == PARTITIONS
                                && readToTheEnd(first, ends) && readToTheEnd(second, ends)
                                && commits(first) && commits(second);
                    });

            // then - every partition is committed at its end
            var committed = brokerAdmin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                    .get(30, TimeUnit.SECONDS);
            assertThat(committed.entrySet().stream()
                    .collect(Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().offset())))
                    .withFailMessage(() -> protocol + ": group '" + group + "' did not commit every partition at its end " + ends
                            + ": " + committed)
                    .isEqualTo(ends);
        }
    }

    /// Whether the consumer has read every partition it owns up to the end offset in `ends`.
    private static boolean readToTheEnd(KafkaConsumer<String, String> consumer, Map<TopicPartition, Long> ends) {
        try {
            return consumer.assignment().stream().allMatch(tp -> consumer.position(tp, Duration.ofSeconds(1)) >= ends.get(tp));
        } catch (org.apache.kafka.common.errors.TimeoutException e) {
            return false;
        }
    }

    /// The end offset of every partition of the topic: other tests in this class write to it too.
    private Map<TopicPartition, Long> endOffsets() throws Exception {
        Map<TopicPartition, OffsetSpec> latest = IntStream.range(0, PARTITIONS).boxed()
                .collect(Collectors.toMap(p -> new TopicPartition(TOPIC, p), _ -> OffsetSpec.latest()));
        return brokerAdmin.listOffsets(latest).all().get(30, TimeUnit.SECONDS).entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().offset()));
    }

    private static boolean commits(KafkaConsumer<String, String> consumer) {
        try {
            consumer.commitSync(Duration.ofSeconds(5));
            return true;
        } catch (CommitFailedException | RebalanceInProgressException e) {
            return false;
        }
    }

    @Test
    void commitsATransactionCoordinatedByAnotherBroker() throws Exception {
        // given
        String transactionalId = transactionalIdNotCoordinatedByTheLowestBroker();
        String group = groupNotCoordinatedByTheLowestBroker("txn-readers");
        var props = clientProps();
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        try (var producer = new KafkaProducer<String, String>(props)) {
            // when - InitProducerId, AddPartitionsToTxn, AddOffsetsToTxn, TxnOffsetCommit and EndTxn
            producer.initTransactions();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(TOPIC, 0, "txn", "committed")).get(30, TimeUnit.SECONDS);
            producer.sendOffsetsToTransaction(Map.of(new TopicPartition(TOPIC, 0), new OffsetAndMetadata(1)),
                    new ConsumerGroupMetadata(group));
            producer.commitTransaction();
        }

        // then - the offsets become visible once the commit markers reach the group coordinator
        Awaitility.await("the transaction's offsets for group '" + group + "' to be committed")
                .atMost(Duration.ofSeconds(30))
                .pollInterval(Duration.ofMillis(500))
                .untilAsserted(() -> {
                    var committed = brokerAdmin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS);
                    assertThat(committed.get(new TopicPartition(TOPIC, 0)))
                            .withFailMessage(() -> "The transaction's offsets for group '" + group + "' were not committed: " + committed)
                            .isNotNull();
                });
    }

    /// Fetching a group's offsets and initializing a transaction create `__consumer_offsets` and
    /// `__transaction_state`, so the gateway's first metadata load already knows the coordinators. The
    /// offset fetch finds the group's coordinator without the group having to exist; describing an
    /// unknown group fails with `GROUP_ID_NOT_FOUND` since Kafka 4.0 (KIP-1043).
    private void createCoordinatorTopics() throws Exception {
        brokerAdmin.listConsumerGroupOffsets("warm-up").partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS);
        var props = new Properties();
        props.put("bootstrap.servers", cluster.bootstrapServers());
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "warm-up");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(props)) {
            producer.initTransactions();
        }
    }

    /// The first `<prefix>-<n>` group whose `__consumer_offsets` partition is led by a broker other than 1.
    private String groupNotCoordinatedByTheLowestBroker(String prefix) throws Exception {
        return idNotCoordinatedByTheLowestBroker("__consumer_offsets", prefix);
    }

    /// The first `txn-<n>` id whose `__transaction_state` partition is led by a broker other than 1.
    private String transactionalIdNotCoordinatedByTheLowestBroker() throws Exception {
        return idNotCoordinatedByTheLowestBroker("__transaction_state", "txn");
    }

    /// The first `<prefix>-<n>` id whose partition of the coordinator topic is led by a broker other than 1, with
    /// Kafka's own mapping (`GroupCoordinator.partitionFor`, `TransactionStateManager.partitionFor`): that leader
    /// is the id's coordinator. Asking the brokers instead (`describeConsumerGroups`) fails for a group that does
    /// not exist yet since Kafka 4.0.
    private String idNotCoordinatedByTheLowestBroker(String coordinatorTopic, String prefix) throws Exception {
        List<TopicPartitionInfo> partitions = brokerAdmin.describeTopics(List.of(coordinatorTopic))
                .allTopicNames().get(30, TimeUnit.SECONDS).get(coordinatorTopic).partitions();
        return IntStream.range(0, 100).mapToObj(n -> prefix + "-" + n)
                .filter(id -> {
                    Node leader = partitions.get(Utils.abs(id.hashCode()) % partitions.size()).leader();
                    return leader.id() != 1;
                })
                .findFirst().orElseThrow();
    }

    private void produce(int records) throws Exception {
        var props = clientProps();
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(props)) {
            for (int partition = 0; partition < records; partition++) {
                producer.send(new ProducerRecord<>(TOPIC, partition % PARTITIONS, "key", "value-" + partition))
                        .get(30, TimeUnit.SECONDS);
            }
        }
    }

    private KafkaConsumer<String, String> consumer(String group, GroupProtocol protocol) {
        var props = clientProps();
        props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        props.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, protocol.name());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return new KafkaConsumer<>(props);
    }

    private Properties clientProps() {
        var props = new Properties();
        props.put("bootstrap.servers", gatewayBootstrap);
        props.put(SECURITY_PROTOCOL_CONFIG, "SASL_PLAINTEXT");
        props.put(SaslConfigs.SASL_MECHANISM, "PLAIN");
        props.put(SaslConfigs.SASL_JAAS_CONFIG, "org.apache.kafka.common.security.plain.PlainLoginModule required "
                + "username=\"" + CLIENT + "\" password=\"" + CLIENT_PASSWORD + "\";");
        return props;
    }

    /// The gateway's dynamic config: one PLAIN client with access to everything.
    private void writeConfigSnapshot() throws Exception {
        var auth = new AuthConfig(Set.of("PLAIN"),
                Map.of(CLIENT, new ClientConfig("PLAIN", HashedPassword.fromPlaintext(Mechanism.PLAIN, CLIENT_PASSWORD))));
        var allowAll = new RoleConfig(List.of(
                new AclConfig(new ResourceConfig(ResourceType.TOPIC, "", PatternType.PREFIXED), AclOperation.ALL),
                new AclConfig(new ResourceConfig(ResourceType.GROUP, "", PatternType.PREFIXED), AclOperation.ALL),
                new AclConfig(new ResourceConfig(ResourceType.TRANSACTIONAL_ID, "", PatternType.PREFIXED), AclOperation.ALL),
                new AclConfig(new ResourceConfig(ResourceType.CLUSTER, null), AclOperation.ALL)));
        var rbac = new RbacConfig(Map.of("allow-all", allowAll),
                Map.of("clients", new GroupConfig(List.of(CLIENT), List.of("allow-all"))));
        var config = new DynamicConfig(Map.of(), auth, rbac, null);
        var props = new Properties();
        props.put("bootstrap.servers", cluster.bootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(props)) {
            producer.send(new ProducerRecord<>(CONFIG_TOPIC, "config", JsonMapper.builder().build().writeValueAsString(config)))
                    .get(30, TimeUnit.SECONDS);
        }
    }
}
