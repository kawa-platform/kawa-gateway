package io.jonasg.kawa.it;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.jonasg.kawa.config.AclConfig;
import io.jonasg.kawa.config.AdminAuthConfig;
import io.jonasg.kawa.config.AdminConfig;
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
import io.jonasg.kawa.server.KafkaGateway;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.CreateTopicsOptions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.slf4j.LoggerFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.clients.CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG;
import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static io.jonasg.kawa.test.KawaAssertions.assertThatThrownBy;

/// A broker that does not let the gateway create the flows topic. The gateway connects as `User:ANONYMOUS`,
/// which [GatewayTestSupport]'s broker makes a super user, so this needs a broker of its own.
@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class DataFlowsTopicWithoutCreatePermissionIT {

    private static final String CONFIG_TOPIC = "__kawa";
    private static final String FLOWS_TOPIC = "it-flows-denied";
    private static final String TOPIC = "orders";
    private static final String USER = "gateway-it";
    private static final String PASSWORD = "gateway-it-secret";

    @Container
    static KafkaContainer kafka = new KafkaContainer(KafkaImage.KAFKA_NATIVE)
            .withEnv("KAFKA_AUTHORIZER_CLASS_NAME", "org.apache.kafka.metadata.authorizer.StandardAuthorizer")
            .withEnv("KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND", "true");

    private final HttpClient http = HttpClient.newHttpClient();
    private final Logger logger = (Logger) LoggerFactory.getLogger("io.jonasg.kawa.server.FlowsTopicProvisioner");
    private final ListAppender<ILoggingEvent> logs = new ListAppender<>();
    private AdminClient brokerAdmin;
    private KafkaGateway gateway;

    @BeforeAll
    void setUp() throws Exception {
        brokerAdmin = AdminClient.create(Map.of(BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()));
        brokerAdmin.createTopics(List.of(
                new NewTopic(CONFIG_TOPIC, 1, (short) 1).configs(Map.of("cleanup.policy", "compact")),
                new NewTopic(TOPIC, 1, (short) 1))).all().get();
        createTransactionStateTopic();
        writeConfigSnapshot();
        denyCreatingTheFlowsTopic();

        logs.start();
        logger.addAppender(logs);
        gateway = new KafkaGateway(new BootstrapConfig(
                List.of(new ListenerConfig("127.0.0.1", 0)),
                Map.of("default", new ClusterConfig(List.of(kafka.getBootstrapServers()))),
                new AdvertisedListener(1, "localhost", 0),
                null,
                new AdminConfig(true, "127.0.0.1", 0, null, AdminAuthConfig.none()),
                CONFIG_TOPIC,
                null,
                FLOWS_TOPIC));
        gateway.start();
    }

    @AfterAll
    void tearDown() {
        logger.detachAppender(logs);
        if (gateway != null) {
            gateway.stop();
        }
        if (brokerAdmin != null) {
            brokerAdmin.close();
        }
    }

    @Test
    @Order(1)
    void servesClientTrafficAndLogsTheMissingCreatePermission() throws Exception {
        // when
        var producerProps = gatewayClientProps();
        producerProps.put("key.serializer", StringSerializer.class);
        producerProps.put("value.serializer", StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(producerProps)) {
            producer.send(new ProducerRecord<>(TOPIC, "key", "value")).get(30, TimeUnit.SECONDS);
        }

        // then
        assertThat(consumeFromBroker()).containsExactly("value");
        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(List.copyOf(logs.list))
                        .withFailMessage(() -> "no ERROR naming the topic and CREATE: " + logs.list)
                        .anySatisfy(event -> {
                            assertThat(event.getLevel()).isEqualTo(Level.ERROR);
                            assertThat(event.getFormattedMessage()).contains(FLOWS_TOPIC, "CREATE");
                        }));
        assertThat(brokerAdmin.listTopics().names().get(10, TimeUnit.SECONDS)).doesNotContain(FLOWS_TOPIC);
    }

    @Test
    @Order(2)
    void createsTheFlowsTopicOnTheNextSwitchOnOnceAllowed() throws Exception {
        // given
        brokerAdmin.deleteAcls(List.of(AclBindingFilter.ANY)).all().get(10, TimeUnit.SECONDS);
        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(this::validateCreatingTheProbeTopic);

        // when
        switchDataFlows(false);
        switchDataFlows(true);

        // then
        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(brokerAdmin.listTopics().names().get(10, TimeUnit.SECONDS))
                        .withFailMessage(() -> "the flows topic was not created on the next switch-on")
                        .contains(FLOWS_TOPIC));
    }

    private void switchDataFlows(boolean enabled) throws Exception {
        var request = HttpRequest.newBuilder(
                        URI.create("http://127.0.0.1:" + gateway.adminBoundPort() + "/modules/data-flows?consistency=applied"))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString("{\"enabled\":" + enabled + "}"))
                .build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode())
                .withFailMessage(() -> "switching data-flows failed: " + response.body())
                .isEqualTo(200);
    }

    /// The gateway writes its config transactionally. The broker creates `__transaction_state` on the first
    /// transaction, so that happens before creating topics is denied.
    private void createTransactionStateTopic() {
        var props = new Properties();
        props.put(BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put("key.serializer", StringSerializer.class);
        props.put("value.serializer", StringSerializer.class);
        props.put("transactional.id", "data-flows-it-warmup");
        try (var producer = new KafkaProducer<String, String>(props)) {
            producer.initTransactions();
        }
    }

    private void writeConfigSnapshot() throws Exception {
        var auth = new AuthConfig(Set.of("PLAIN"), Map.of(USER,
                new ClientConfig("PLAIN", HashedPassword.fromPlaintext(Mechanism.PLAIN, PASSWORD))));
        var role = new RoleConfig(List.of(
                new AclConfig(new ResourceConfig(ResourceType.TOPIC, "", PatternType.PREFIXED), AclOperation.ALL),
                new AclConfig(new ResourceConfig(ResourceType.CLUSTER, null), AclOperation.ALL)));
        var rbac = new RbacConfig(Map.of("allow-all", role),
                Map.of("it", new GroupConfig(List.of(USER), List.of("allow-all"))));
        var config = new DynamicConfig(Map.of(), auth, rbac, null)
                .upsertModule(new ModuleConfig(ModuleId.DATA_FLOWS, true));
        var props = new Properties();
        props.put(BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put("key.serializer", StringSerializer.class);
        props.put("value.serializer", StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(props)) {
            producer.send(new ProducerRecord<>(CONFIG_TOPIC, "config", JsonMapper.builder().build().writeValueAsString(config)))
                    .get();
        }
    }

    /// Creating a topic is allowed by CREATE on the cluster or, failing that, on the topic, so both are denied.
    /// A topic no ACL matches stays open to everyone, so the probe has to carry a name the topic ACL matches.
    /// An ACL on the cluster ends "allow everyone" for it, so the gateway's other cluster operations are
    /// allowed explicitly, as is describing the flows topic.
    private void denyCreatingTheFlowsTopic() throws Exception {
        var cluster = new ResourcePattern(ResourceType.CLUSTER, "kafka-cluster", PatternType.LITERAL);
        var flowsTopic = new ResourcePattern(ResourceType.TOPIC, FLOWS_TOPIC, PatternType.LITERAL);
        var flowsTopicPrefix = new ResourcePattern(ResourceType.TOPIC, FLOWS_TOPIC, PatternType.PREFIXED);
        brokerAdmin.createAcls(List.of(
                anonymous(cluster, AclOperation.ALL, AclPermissionType.ALLOW),
                anonymous(cluster, AclOperation.CREATE, AclPermissionType.DENY),
                anonymous(flowsTopic, AclOperation.DESCRIBE, AclPermissionType.ALLOW),
                anonymous(flowsTopic, AclOperation.DESCRIBE_CONFIGS, AclPermissionType.ALLOW),
                anonymous(flowsTopicPrefix, AclOperation.CREATE, AclPermissionType.DENY))).all().get();
        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThatThrownBy(this::validateCreatingTheProbeTopic)
                        .hasCauseInstanceOf(TopicAuthorizationException.class));
    }

    /// Asks the broker whether it would create a topic the flows topic's ACL matches, without creating it.
    private void validateCreatingTheProbeTopic() throws Exception {
        brokerAdmin.createTopics(List.of(new NewTopic(FLOWS_TOPIC + "-probe", 1, (short) 1)),
                        new CreateTopicsOptions().validateOnly(true))
                .all().get(10, TimeUnit.SECONDS);
    }

    private static AclBinding anonymous(ResourcePattern resource, AclOperation operation, AclPermissionType permission) {
        return new AclBinding(resource, new AccessControlEntry("User:ANONYMOUS", "*", operation, permission));
    }

    private Properties gatewayClientProps() {
        return GatewayTestSupport.saslProps("localhost:" + gateway.boundPort());
    }

    private List<String> consumeFromBroker() {
        var props = new Properties();
        props.put(BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put("key.deserializer", StringDeserializer.class);
        props.put("value.deserializer", StringDeserializer.class);
        try (var consumer = new KafkaConsumer<String, String>(props)) {
            var partition = new TopicPartition(TOPIC, 0);
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            var values = new ArrayList<String>();
            Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> {
                consumer.poll(Duration.ofMillis(200)).forEach(record -> values.add(record.value()));
                return !values.isEmpty();
            });
            return values;
        }
    }
}
