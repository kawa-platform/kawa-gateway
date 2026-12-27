package io.jonasg.kawa.it;

import io.jonasg.kawa.config.AclConfig;
import io.jonasg.kawa.config.AdminAuthConfig;
import io.jonasg.kawa.config.AdminConfig;
import io.jonasg.kawa.config.AuthConfig;
import io.jonasg.kawa.config.GovernanceConfig;
import io.jonasg.kawa.config.GovernanceRuleConfig;
import io.jonasg.kawa.config.GovernanceRuleConfig.Expression;
import io.jonasg.kawa.config.GovernanceRuleConfig.Selector;
import io.jonasg.kawa.config.GroupConfig;
import io.jonasg.kawa.config.ModuleConfig;
import io.jonasg.kawa.config.ModuleId;
import io.jonasg.kawa.config.RbacConfig;
import io.jonasg.kawa.config.ResourceConfig;
import io.jonasg.kawa.config.RoleConfig;
import io.jonasg.kawa.dataflows.FlowEdge;
import io.jonasg.kawa.dataflows.FlowEdgeKind;
import io.modelcontextprotocol.client.McpClient;
import io.modelcontextprotocol.client.transport.HttpClientStreamableHttpTransport;
import io.modelcontextprotocol.spec.McpSchema;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.errors.PolicyViolationException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static io.jonasg.kawa.test.KawaAssertions.assertThatThrownBy;
import static org.apache.kafka.clients.CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG;

/// The data-flows module counting what real Kafka clients write and read. Every test uses its own topic and
/// `client.id`, as the gateway and its counts are shared by the class.
class DataFlowsCaptureIT extends AdminHTTPTestSupport {

    private static final String CHECKOUT = "checkout";
    private static final String CHECKOUT_PASSWORD = "checkout-secret";

    @Override
    protected List<ModuleConfig> modules() {
        return List.of(new ModuleConfig(ModuleId.DATA_FLOWS, true), new ModuleConfig(ModuleId.MCP, true));
    }

    @Override
    protected AdminConfig adminConfig() {
        return new AdminConfig(true, "127.0.0.1", 0, null, AdminAuthConfig.none(), "https://kawa.example.com");
    }

    @Override
    protected Map<String, String> virtualTopics() {
        return Map.of("eu.orders", "orders-physical", "eu.payments", "payments-physical");
    }

    @Override
    protected List<NewTopic> initialTopics() {
        return List.of("orders", "unacked", "analytics", "reads", "quiet", "secret", "orders-physical", "payments-physical",
                        "peeked").stream()
                .map(name -> new NewTopic(name, 1, (short) 1))
                .toList();
    }

    @Override
    protected AuthConfig authConfig() {
        return new AuthConfig(Set.of("PLAIN"), Map.of(
                DEFAULT_PRINCIPAL, client("PLAIN", DEFAULT_PASSWORD),
                CHECKOUT, client("PLAIN", CHECKOUT_PASSWORD)));
    }

    /// `checkout` may write and read `orders`, but only describe `secret`, so its requests for it reach the
    /// gateway and are denied there.
    @Override
    protected RbacConfig rbacConfig() {
        var defaults = super.rbacConfig();
        var checkoutRole = new RoleConfig(List.of(
                new AclConfig(new ResourceConfig(ResourceType.TOPIC, "orders", PatternType.LITERAL), AclOperation.ALL),
                new AclConfig(new ResourceConfig(ResourceType.TOPIC, "secret", PatternType.LITERAL), AclOperation.DESCRIBE),
                new AclConfig(new ResourceConfig(ResourceType.CLUSTER, null), AclOperation.ALL)));
        return new RbacConfig(
                Map.of("allow-all", defaults.roles().get("allow-all"), "checkout-role", checkoutRole),
                Map.of("it-defaults", defaults.groups().get("it-defaults"),
                        "checkout-group", new GroupConfig(List.of(CHECKOUT), List.of("checkout-role"))));
    }

    @Override
    protected GovernanceConfig governanceConfig() {
        return new GovernanceConfig(Map.of("naming", new GovernanceRuleConfig("naming",
                "Topic names start with 'team.'.", null, Selector.topic(),
                Expression.cel("topic.name.startsWith('team.')"))));
    }

    @Test
    void showsWhatAnApplicationWrites() throws Exception {
        // given
        var before = Instant.now();

        // when
        try (var producer = producer(CHECKOUT, CHECKOUT_PASSWORD, "checkout-svc-1", Map.of())) {
            for (int i = 0; i < 100; i++) {
                producer.send(new ProducerRecord<>("orders", "value-" + i));
            }
            producer.flush();
        }

        // then
        eventually(() -> assertThat(edges("checkout-svc")).singleElement().satisfies(edge -> {
            assertThat(edge.kind()).isEqualTo(FlowEdgeKind.WRITES);
            assertThat(edge.principal()).isEqualTo(CHECKOUT);
            assertThat(edge.topic()).isEqualTo("orders");
            assertThat(edge.lastSeen()).isBetween(before.minusSeconds(2), Instant.now().plusSeconds(1));
            assertThat(edge.clientIds()).containsExactly("checkout-svc-1");
            assertThat(edge.hosts()).isEqualTo(1);
        }));
    }

    @Test
    void showsWritesWithoutAcknowledgement() throws Exception {
        // when
        try (var producer = producer("fire-and-forget", Map.of("acks", "0", "enable.idempotence", "false"))) {
            for (int i = 0; i < 5; i++) {
                producer.send(new ProducerRecord<>("unacked", "value-" + i));
            }
            producer.flush();
        }

        // then
        eventually(() -> assertThat(edges("fire-and-forget")).singleElement()
                .extracting(FlowEdge::topic)
                .isEqualTo("unacked"));
    }

    @Test
    void countsGeneratedClientIdsTowardOneApplication() throws Exception {
        // when
        for (String clientId : List.of("analytics-svc-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11", "analytics-svc")) {
            try (var producer = producer(clientId, Map.of())) {
                producer.send(new ProducerRecord<>("analytics", "value")).get(30, TimeUnit.SECONDS);
            }
        }

        // then
        eventually(() -> assertThat(edges("analytics-svc")).singleElement().satisfies(edge -> {
            assertThat(edge.clientIds())
                    .containsExactlyInAnyOrder("analytics-svc-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11", "analytics-svc");
        }));
    }

    @Test
    void showsWhatAnApplicationReads() throws Exception {
        // given: written past the gateway, so only the read is counted
        produceToBroker("reads", 10);

        // when
        try (var consumer = consumer("reader-svc", "reads")) {
            poll(consumer, 10);
        }

        // then
        eventually(() -> assertThat(edges("reader-svc")).singleElement().satisfies(edge -> {
            assertThat(edge.kind()).isEqualTo(FlowEdgeKind.READS);
            assertThat(edge.topic()).isEqualTo("reads");
        }));
    }

    @Test
    void countsNothingForAConsumerThatReceivesNoRecords() {
        // when
        try (var consumer = consumer("idle-svc", "quiet")) {
            consumer.poll(Duration.ofSeconds(3));
        }

        // then
        assertThat(edges("idle-svc"))
                .withFailMessage(() -> "empty fetches were counted: " + edges("idle-svc"))
                .isEmpty();
    }

    @Test
    void countsNothingForRequestsRbacDenies() throws Exception {
        // given
        produceToBroker("secret", 1);

        // when
        try (var producer = producer(CHECKOUT, CHECKOUT_PASSWORD, "intruder-svc", Map.of())) {
            assertThatThrownBy(() -> producer.send(new ProducerRecord<>("secret", "value")).get(30, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(TopicAuthorizationException.class);
        }
        var consumerProps = clientProps(CHECKOUT, CHECKOUT_PASSWORD, "intruder-svc");
        try (var consumer = consumer(consumerProps, "secret")) {
            assertThatThrownBy(() -> poll(consumer, 1)).isInstanceOf(TopicAuthorizationException.class);
        }

        // then
        assertThat(edges("intruder-svc"))
                .withFailMessage(() -> "denied requests were counted: " + edges("intruder-svc"))
                .isEmpty();
    }

    @Test
    void countsNothingForRequestsGovernanceRejects() {
        // when
        try (var admin = AdminClient.create(clientProps(DEFAULT_PRINCIPAL, DEFAULT_PASSWORD, "rejected-svc"))) {
            assertThatThrownBy(() -> admin.createTopics(List.of(new NewTopic("misc.rejected", 1, (short) 1)))
                    .all().get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(PolicyViolationException.class);
        }

        // then
        assertThat(edges("rejected-svc"))
                .withFailMessage(() -> "a rejected request was counted: " + edges("rejected-svc"))
                .isEmpty();
    }

    @Test
    void namesTheVirtualTopicAnApplicationWritesTo() throws Exception {
        // when
        try (var producer = producer("eu-writer-svc", Map.of())) {
            producer.send(new ProducerRecord<>("eu.orders", "value")).get(30, TimeUnit.SECONDS);
        }

        // then
        eventually(() -> assertThat(edges("eu-writer-svc")).singleElement().satisfies(edge -> {
            assertThat(edge.topic()).isEqualTo("eu.orders");
            assertThat(edge.physicalTopic()).isEqualTo("orders-physical");
        }));
    }

    @Test
    void namesTheVirtualTopicAnApplicationKeepsReadingThroughIncrementalFetches() throws Exception {
        // given
        produceToBroker("payments-physical", 5);
        try (var consumer = consumer("eu-reader-svc", "eu.payments")) {
            poll(consumer, 5);
            // the fetch session goes on without naming the topic while the offset does not move
            consumer.poll(Duration.ofSeconds(2));

            // when
            produceToBroker("payments-physical", 5);
            poll(consumer, 5);
        }

        // then
        eventually(() -> assertThat(edges("eu-reader-svc")).singleElement().satisfies(edge -> {
            assertThat(edge.topic()).isEqualTo("eu.payments");
            assertThat(edge.physicalTopic()).isEqualTo("payments-physical");
        }));
    }

    @Test
    void countsNothingForMcpPeeksOrAdminApiCalls() throws Exception {
        // given
        produceToBroker("peeked", 3);

        // when
        var client = McpClient.sync(HttpClientStreamableHttpTransport.builder(baseUrl()).endpoint("/mcp").build())
                .requestTimeout(Duration.ofSeconds(30))
                .build();
        try {
            client.initialize();
            var peeked = client.callTool(new McpSchema.CallToolRequest("peek_records", Map.of("topic", "peeked", "limit", 3)));
            assertThat(peeked.isError()).withFailMessage(() -> "peek_records failed: " + peeked.content()).isFalse();
        } finally {
            client.closeGracefully();
        }
        assertThat(httpExec(reqBuilder("/topics").GET().build())).hasStatusCode(200);

        // then
        assertThat(gateway.flowCapture().snapshot())
                .withFailMessage(() -> "kawa's own reads were counted: " + gateway.flowCapture().snapshot())
                .noneMatch(edge -> edge.topic().equals("peeked"));
    }

    private static List<FlowEdge> edges(String application) {
        return gateway.flowCapture().snapshot().stream()
                .filter(edge -> application.equals(edge.application()))
                .toList();
    }

    private static Properties clientProps(String user, String password, String clientId) {
        var props = saslProps(gatewayBootstrap);
        props.put(SaslConfigs.SASL_JAAS_CONFIG, "org.apache.kafka.common.security.plain.PlainLoginModule required "
                + "username=\"" + user + "\" password=\"" + password + "\";");
        props.put("client.id", clientId);
        return props;
    }

    private static KafkaProducer<String, String> producer(String clientId, Map<String, String> overrides) {
        return producer(DEFAULT_PRINCIPAL, DEFAULT_PASSWORD, clientId, overrides);
    }

    private static KafkaProducer<String, String> producer(
            String user, String password, String clientId, Map<String, String> overrides) {
        var props = clientProps(user, password, clientId);
        props.put("key.serializer", StringSerializer.class);
        props.put("value.serializer", StringSerializer.class);
        props.putAll(overrides);
        return new KafkaProducer<>(props);
    }

    private static KafkaConsumer<String, String> consumer(String clientId, String topic) {
        return consumer(clientProps(DEFAULT_PRINCIPAL, DEFAULT_PASSWORD, clientId), topic);
    }

    /// A consumer of partition 0 from its start, without a consumer group.
    private static KafkaConsumer<String, String> consumer(Properties props, String topic) {
        props.put("key.deserializer", StringDeserializer.class);
        props.put("value.deserializer", StringDeserializer.class);
        var consumer = new KafkaConsumer<String, String>(props);
        var partition = new TopicPartition(topic, 0);
        consumer.assign(List.of(partition));
        consumer.seek(partition, 0);
        return consumer;
    }

    private static void poll(KafkaConsumer<String, String> consumer, int count) {
        int received = 0;
        var deadline = Instant.now().plusSeconds(30);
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
