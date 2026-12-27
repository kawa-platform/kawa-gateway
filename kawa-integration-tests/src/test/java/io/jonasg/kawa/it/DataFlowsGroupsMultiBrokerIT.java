package io.jonasg.kawa.it;

import io.jonasg.kawa.config.AclConfig;
import io.jonasg.kawa.config.AdvertisedListener;
import io.jonasg.kawa.config.AuthConfig;
import io.jonasg.kawa.config.BootstrapConfig;
import io.jonasg.kawa.config.ClientConfig;
import io.jonasg.kawa.config.ClusterConfig;
import io.jonasg.kawa.config.DynamicConfig;
import io.jonasg.kawa.config.GroupConfig;
import io.jonasg.kawa.config.HashedPassword;
import io.jonasg.kawa.config.ListenerConfig;
import io.jonasg.kawa.config.Mechanism;
import io.jonasg.kawa.config.ModuleConfig;
import io.jonasg.kawa.config.ModuleId;
import io.jonasg.kawa.config.RbacConfig;
import io.jonasg.kawa.config.ResourceConfig;
import io.jonasg.kawa.config.RoleConfig;
import io.jonasg.kawa.dataflows.FlowEdge;
import io.jonasg.kawa.server.KafkaGateway;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.config.SaslConfigs;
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
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.apache.kafka.clients.CommonClientConfigs.SECURITY_PROTOCOL_CONFIG;
import static org.assertj.core.api.Assertions.assertThat;

/// A consumer group's read edges through the gateway in front of a three-broker cluster, where the consumer's
/// coordinator and fetch connections go through different brokers.
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class DataFlowsGroupsMultiBrokerIT {

    private static final String CONFIG_TOPIC = "__kawa";
    private static final String TOPIC = "orders";
    private static final int PARTITIONS = 1;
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
                null,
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

    @Test
    void namesTheGroupWhenItsCoordinatorIsNotTheBrokerFetchedFrom() throws Exception {
        // given: the coordinator of the group is another broker than the leader of the fetched partition
        int leader = brokerAdmin.describeTopics(List.of(TOPIC)).allTopicNames().get(30, TimeUnit.SECONDS)
                .get(TOPIC).partitions().getFirst().leader().id();
        String group = groupNotCoordinatedBy(leader);
        var producerProps = clientProps();
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(producerProps)) {
            producer.send(new ProducerRecord<>(TOPIC, "value")).get(30, TimeUnit.SECONDS);
        }
        var consumerProps = clientProps();
        consumerProps.put("client.id", "analytics-svc");
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        // when
        try (var consumer = new KafkaConsumer<String, String>(consumerProps)) {
            consumer.subscribe(List.of(TOPIC));
            Awaitility.await("group '" + group + "' to read the record")
                    .atMost(Duration.ofSeconds(60))
                    .until(() -> consumer.poll(Duration.ofMillis(200)).count() > 0);
        }

        // then
        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(gateway.flowCapture().snapshot())
                .filteredOn(edge -> "analytics-svc".equals(edge.application()))
                .extracting(FlowEdge::group)
                .containsExactly(group));
    }

    private String groupNotCoordinatedBy(int broker) throws Exception {
        List<TopicPartitionInfo> partitions = brokerAdmin.describeTopics(List.of("__consumer_offsets"))
                .allTopicNames().get(30, TimeUnit.SECONDS).get("__consumer_offsets").partitions();
        return IntStream.range(0, 100).mapToObj(n -> "analytics-" + n)
                .filter(id -> partitions.get(Utils.abs(id.hashCode()) % partitions.size()).leader().id() != broker)
                .findFirst().orElseThrow();
    }

    /// Fetching a group's offsets creates `__consumer_offsets`, so the gateway's first metadata load already
    /// knows the coordinators.
    private void createCoordinatorTopics() throws Exception {
        brokerAdmin.listConsumerGroupOffsets("warm-up").partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS);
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
        var config = new DynamicConfig(Map.of(), auth, rbac, null)
                .upsertModule(new ModuleConfig(ModuleId.DATA_FLOWS, true));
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
