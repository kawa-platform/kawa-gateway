package io.jonasg.kawa.it;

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
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AclBinding;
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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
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

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static io.jonasg.kawa.test.KawaAssertions.assertThatThrownBy;
import static org.apache.kafka.clients.CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG;

/// A broker that does not let the gateway write the flows topic. The gateway connects as `User:ANONYMOUS`,
/// which [GatewayTestSupport]'s broker makes a super user, so this needs a broker of its own.
@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class DataFlowsFlushWithoutWritePermissionIT {

    private static final String CONFIG_TOPIC = "__kawa";
    private static final String FLOWS_TOPIC = "it-flows-read-only";
    private static final String TOPIC = "orders";
    private static final String USER = "gateway-it";
    private static final String PASSWORD = "gateway-it-secret";
    private static final String FLUSH_ERRORS = "kawa_flows_flush_errors_total";

    @Container
    static KafkaContainer kafka = new KafkaContainer(KafkaImage.KAFKA_NATIVE)
            .withEnv("KAFKA_AUTHORIZER_CLASS_NAME", "org.apache.kafka.metadata.authorizer.StandardAuthorizer")
            .withEnv("KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND", "true");

    private final HttpClient http = HttpClient.newHttpClient();
    private AdminClient brokerAdmin;
    private KafkaGateway gateway;

    @BeforeAll
    void setUp() throws Exception {
        brokerAdmin = AdminClient.create(Map.of(BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()));
        brokerAdmin.createTopics(List.of(
                new NewTopic(CONFIG_TOPIC, 1, (short) 1).configs(Map.of("cleanup.policy", "compact")),
                new NewTopic(FLOWS_TOPIC, 1, (short) 1).configs(Map.of("cleanup.policy", "compact")),
                new NewTopic(TOPIC, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
        writeConfigSnapshot();
        denyWritingTheFlowsTopic();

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
        if (gateway != null) {
            gateway.stop();
        }
        if (brokerAdmin != null) {
            brokerAdmin.close();
        }
    }

    @Test
    void countsTheFailedFlushAndKeepsServingClients() throws Exception {
        // when
        produceThroughGateway("before");

        // then
        assertThat(consumeThroughGateway(1)).containsExactly("before");
        Awaitility.await("a failed flush to be counted")
                .atMost(Duration.ofSeconds(90))
                .pollInterval(Duration.ofSeconds(2))
                .untilAsserted(() -> assertThat(flushErrors())
                        .withFailMessage(() -> "No failed flush was counted on /metrics")
                        .isPositive());

        // when
        produceThroughGateway("after");

        // then
        assertThat(consumeThroughGateway(2)).containsExactly("before", "after");
    }

    private void produceThroughGateway(String value) throws Exception {
        var props = gatewayClientProps();
        props.put("key.serializer", StringSerializer.class);
        props.put("value.serializer", StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(props)) {
            producer.send(new ProducerRecord<>(TOPIC, "key", value)).get(30, TimeUnit.SECONDS);
        }
    }

    private List<String> consumeThroughGateway(int count) {
        var props = gatewayClientProps();
        props.put("key.deserializer", StringDeserializer.class);
        props.put("value.deserializer", StringDeserializer.class);
        try (var consumer = new KafkaConsumer<String, String>(props)) {
            var partition = new TopicPartition(TOPIC, 0);
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            var values = new ArrayList<String>();
            Awaitility.await().atMost(Duration.ofSeconds(30)).pollInSameThread().until(() -> {
                consumer.poll(Duration.ofMillis(200)).forEach(record -> values.add(record.value()));
                return values.size() >= count;
            });
            return values;
        }
    }

    private Properties gatewayClientProps() {
        return GatewayTestSupport.saslProps("localhost:" + gateway.boundPort());
    }

    private double flushErrors() throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + gateway.adminBoundPort() + "/metrics")).build();
        return http.send(request, HttpResponse.BodyHandlers.ofString()).body().lines()
                .filter(line -> line.startsWith(FLUSH_ERRORS))
                .mapToDouble(line -> Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1)))
                .sum();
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
        try (var producer = directProducer()) {
            producer.send(new ProducerRecord<>(CONFIG_TOPIC, "config", JsonMapper.builder().build().writeValueAsString(config)))
                    .get(30, TimeUnit.SECONDS);
        }
    }

    /// An ACL on the flows topic ends "allow everyone" for it, so everything is allowed again and only WRITE denied:
    /// the gateway can still find, describe and read the topic.
    private void denyWritingTheFlowsTopic() throws Exception {
        var flowsTopic = new ResourcePattern(ResourceType.TOPIC, FLOWS_TOPIC, PatternType.LITERAL);
        brokerAdmin.createAcls(List.of(
                anonymous(flowsTopic, AclOperation.ALL, AclPermissionType.ALLOW),
                anonymous(flowsTopic, AclOperation.WRITE, AclPermissionType.DENY))).all().get(10, TimeUnit.SECONDS);
        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            try (var producer = directProducer()) {
                assertThatThrownBy(() -> producer.send(new ProducerRecord<>(FLOWS_TOPIC, "probe", null)).get(10, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(TopicAuthorizationException.class);
            }
        });
    }

    private static KafkaProducer<String, String> directProducer() {
        return new KafkaProducer<>(Map.of(
                BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                "key.serializer", StringSerializer.class,
                "value.serializer", StringSerializer.class));
    }

    private static AclBinding anonymous(ResourcePattern resource, AclOperation operation, AclPermissionType permission) {
        return new AclBinding(resource, new AccessControlEntry("User:ANONYMOUS", "*", operation, permission));
    }
}
