package io.jonasg.kawa.it;

import io.jonasg.kawa.config.AdminAuthConfig;
import io.jonasg.kawa.config.AdminConfig;
import io.jonasg.kawa.config.AdvertisedListener;
import io.jonasg.kawa.config.BootstrapConfig;
import io.jonasg.kawa.config.ClusterConfig;
import io.jonasg.kawa.config.ListenerConfig;
import io.jonasg.kawa.dataflows.FlowEdgeKind;
import io.jonasg.kawa.dataflows.FlowGraph;
import io.jonasg.kawa.dataflows.FlowGraphEdge;
import io.jonasg.kawa.dataflows.LineageBasis;
import io.jonasg.kawa.dataflows.Window;
import io.jonasg.kawa.server.KafkaGateway;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.awaitility.core.ThrowingRunnable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static org.apache.kafka.clients.CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG;
import static org.assertj.core.api.Assertions.tuple;

/// Two gateway replicas on one flows topic: both build the same graph from the records in it. The records are written
/// straight to the topic, as DESIGN.md §7 defines them. Each test uses topic names of its own.
@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class DataFlowsGraphReplicasIT {

    private static final String CONFIG_TOPIC = "__kawa";
    private static final String FLOWS_TOPIC = "__kawa_flows";

    @Container
    static KafkaContainer kafka = new KafkaContainer(KafkaImage.KAFKA_NATIVE);

    private final HttpClient http = HttpClient.newHttpClient();
    private KafkaGateway first;
    private KafkaGateway second;
    private KafkaProducer<String, String> producer;

    @BeforeAll
    void setUp() throws Exception {
        try (var admin = AdminClient.create(Map.of(BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(CONFIG_TOPIC, 1, (short) 1)
                    .configs(Map.of("cleanup.policy", "compact")))).all().get();
        }
        first = startReplica();
        second = startReplica();
        producer = new KafkaProducer<>(Map.of(
                BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class));
    }

    @BeforeEach
    void switchDataFlowsOn() throws Exception {
        switchDataFlows(true);
        try (var admin = AdminClient.create(Map.of(BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            eventually(() -> assertThat(admin.listTopics().names().get(10, TimeUnit.SECONDS))
                    .withFailMessage(() -> "the flows topic was not created")
                    .contains(FLOWS_TOPIC));
        }
    }

    @AfterAll
    void tearDown() {
        if (producer != null) {
            producer.close();
        }
        if (first != null) {
            first.stop();
        }
        if (second != null) {
            second.stop();
        }
    }

    @Test
    void showsTheWriteAndTheReadOnBothReplicas() throws Exception {
        // when
        edge("writes", "checkout", "checkout-svc", "ac1-orders", null, Instant.now());
        edge("reads", "analytics", "analytics-svc", "ac1-orders", "analytics", Instant.now());

        // then
        for (var replica : List.of(first, second)) {
            eventually(() -> assertThat(edges(replica, "ac1-orders"))
                    .extracting(FlowGraphEdge::from, FlowGraphEdge::to, FlowGraphEdge::kind)
                    .containsExactlyInAnyOrder(
                            tuple("app:default:checkout:checkout-svc", "topic:default:ac1-orders", FlowEdgeKind.WRITES),
                            tuple("topic:default:ac1-orders", "app:default:analytics:analytics-svc", FlowEdgeKind.READS)));
        }
    }

    @Test
    void infersLineageWithoutWritingItToTheFlowsTopic() throws Exception {
        // when
        edge("reads", "billing", "billing", "ac3-orders", "billing", Instant.now());
        edge("writes", "billing", "billing", "ac3-out", null, Instant.now());

        // then
        for (var replica : List.of(first, second)) {
            eventually(() -> assertThat(edges(replica, "ac3-orders"))
                    .filteredOn(edge -> edge.kind() == FlowEdgeKind.LINEAGE)
                    .extracting(FlowGraphEdge::from, FlowGraphEdge::to, FlowGraphEdge::basis)
                    .containsExactly(tuple("topic:default:ac3-orders", "topic:default:ac3-out", LineageBasis.INFERRED)));
        }
        assertThat(flowsTopicKeys())
                .filteredOn(key -> key.contains("ac3-"))
                .hasSize(2)
                .noneMatch(key -> key.contains("\"kind\":\"lineage\""));
    }

    @Test
    void removesATombstonedEdgeOnBothReplicas() throws Exception {
        // given
        var key = edge("writes", "checkout", "checkout-svc", "ac6-orders", null, Instant.now());
        for (var replica : List.of(first, second)) {
            eventually(() -> assertThat(edges(replica, "ac6-orders")).hasSize(1));
        }

        // when
        send(key, null);

        // then
        for (var replica : List.of(first, second)) {
            eventually(() -> assertThat(edges(replica, "ac6-orders")).isEmpty());
        }
    }

    @Test
    void leavesOutEdgesPastTheStoredRetentionOnBothReplicas() throws Exception {
        // given
        edge("writes", "checkout", "checkout-svc", "retention-orders", null, Instant.now().minus(Duration.ofHours(2)));
        for (var replica : List.of(first, second)) {
            eventually(() -> assertThat(edges(replica, "retention-orders")).hasSize(1));
        }

        try {
            // when
            putRetention("1h");

            // then
            for (var replica : List.of(first, second)) {
                eventually(() -> assertThat(edges(replica, "retention-orders")).isEmpty());
            }
        } finally {
            putRetention("30d");
        }
    }

    @Test
    void emptiesTheGraphWhileOffAndRebuildsItFromTheTopicWhenOnAgain() throws Exception {
        // given
        edge("writes", "checkout", "checkout-svc", "switch-orders", null, Instant.now());
        for (var replica : List.of(first, second)) {
            eventually(() -> assertThat(edges(replica, "switch-orders")).hasSize(1));
        }

        // when
        switchDataFlows(false);

        // then
        for (var replica : List.of(first, second)) {
            eventually(() -> assertThat(graph(replica).edges()).isEmpty());
        }

        // when
        edge("reads", "analytics", "analytics-svc", "switch-orders", null, Instant.now());
        switchDataFlows(true);

        // then
        for (var replica : List.of(first, second)) {
            eventually(() -> assertThat(edges(replica, "switch-orders"))
                    .extracting(FlowGraphEdge::kind)
                    .containsExactlyInAnyOrder(FlowEdgeKind.WRITES, FlowEdgeKind.READS));
        }
    }

    @Test
    void showsEarlierEdgesOnAReplicaStartedLater() throws Exception {
        // given
        edge("writes", "checkout", "checkout-svc", "late-orders", null, Instant.now());

        // when
        var late = startReplica();

        // then
        try {
            eventually(() -> assertThat(edges(late, "late-orders")).hasSize(1));
        } finally {
            late.stop();
        }
    }

    private static void eventually(ThrowingRunnable assertion) {
        Awaitility.await()
                .atMost(Duration.ofSeconds(30))
                .pollInterval(Duration.ofMillis(500))
                .untilAsserted(assertion);
    }

    private static FlowGraph graph(KafkaGateway replica) {
        return replica.flowGraph().flows(Window.H24, null).graph();
    }

    private static List<FlowGraphEdge> edges(KafkaGateway replica, String topic) {
        var node = "topic:default:" + topic;
        return graph(replica).edges().stream()
                .filter(edge -> edge.from().equals(node) || edge.to().equals(node))
                .toList();
    }

    /// Writes an edge record and returns its key.
    private String edge(String kind, String principal, String app, String topic, String group, Instant lastSeen) throws Exception {
        var key = "{\"t\":\"edge\"," + identity(kind, principal, app, topic, group) + "}";
        var seen = lastSeen.truncatedTo(ChronoUnit.SECONDS);
        send(key, """
                {"firstSeen":"%s","lastSeen":"%s","physical":"%s","clientIds":["%s-1"],"hosts":1,"v":1}"""
                .formatted(seen, seen, topic, app));
        return key;
    }

    private static String identity(String kind, String principal, String app, String topic, String group) {
        return """
                "vc":"default","kind":"%s","principal":"%s","app":"%s","topic":"%s\""""
                .formatted(kind, principal, app, topic)
                + (group == null ? "" : ",\"group\":\"" + group + "\"");
    }

    private void send(String key, String value) throws Exception {
        producer.send(new ProducerRecord<>(FLOWS_TOPIC, key, value)).get(10, TimeUnit.SECONDS);
    }

    private List<String> flowsTopicKeys() {
        var partition = new TopicPartition(FLOWS_TOPIC, 0);
        try (var consumer = new KafkaConsumer<String, String>(Map.of(
                BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class))) {
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            long end = consumer.endOffsets(List.of(partition)).get(partition);
            var keys = new ArrayList<String>();
            Awaitility.await().atMost(Duration.ofSeconds(30)).pollInSameThread().until(() -> {
                consumer.poll(Duration.ofMillis(200)).forEach(record -> keys.add(record.key()));
                return consumer.position(partition) >= end;
            });
            return keys;
        }
    }

    private void switchDataFlows(boolean enabled) throws Exception {
        put("/modules/data-flows?consistency=applied", "{\"enabled\":" + enabled + "}");
    }

    private void putRetention(String retention) throws Exception {
        put("/flows/settings?consistency=applied", "{\"retention\":\"" + retention + "\"}");
    }

    private void put(String path, String body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + first.adminBoundPort() + path))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(body))
                .build();
        assertThat(http.send(request, HttpResponse.BodyHandlers.ofString())).hasStatusCode(200);
    }

    private KafkaGateway startReplica() throws Exception {
        var bootstrap = new BootstrapConfig(
                List.of(new ListenerConfig("127.0.0.1", 0)),
                Map.of("default", new ClusterConfig(List.of(kafka.getBootstrapServers()))),
                new AdvertisedListener(1, "localhost", 0),
                null,
                new AdminConfig(true, "127.0.0.1", 0, null, AdminAuthConfig.none()),
                CONFIG_TOPIC);
        var gateway = new KafkaGateway(bootstrap);
        gateway.start();
        return gateway;
    }
}
