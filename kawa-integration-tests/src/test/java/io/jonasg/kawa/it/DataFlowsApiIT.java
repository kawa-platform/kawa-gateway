package io.jonasg.kawa.it;

import io.jonasg.kawa.config.AdminAuthConfig;
import io.jonasg.kawa.config.AdminConfig;
import io.jonasg.kawa.config.AdvertisedListener;
import io.jonasg.kawa.config.BootstrapConfig;
import io.jonasg.kawa.config.ClusterConfig;
import io.jonasg.kawa.config.ListenerConfig;
import io.jonasg.kawa.server.KafkaGateway;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.awaitility.core.ThrowingRunnable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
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
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static net.javacrumbs.jsonunit.assertj.JsonAssertions.assertThatJson;
import static net.javacrumbs.jsonunit.assertj.JsonAssertions.json;
import static org.apache.kafka.clients.CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG;

/// The flow graph, the flow summary and a topic's flows through the admin API of two gateway replicas, from records
/// written to the flows topic as DESIGN.md §7 defines them.
@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class DataFlowsApiIT {

    private static final String CONFIG_TOPIC = "__kawa";
    private static final String FLOWS_TOPIC = "__kawa_flows";

    @Container
    static KafkaContainer kafka = new KafkaContainer(KafkaImage.KAFKA_NATIVE);

    private final HttpClient http = HttpClient.newHttpClient();
    private KafkaGateway first;
    private KafkaGateway second;

    @BeforeAll
    void setUp() throws Exception {
        try (var admin = AdminClient.create(Map.of(BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(CONFIG_TOPIC, 1, (short) 1)
                    .configs(Map.of("cleanup.policy", "compact")))).all().get();
            first = startReplica();
            second = startReplica();
            switchDataFlows(true);
            eventually(() -> assertThat(admin.listTopics().names().get(10, TimeUnit.SECONDS))
                    .withFailMessage(() -> "the flows topic was not created")
                    .contains(FLOWS_TOPIC));
        }
        try (var producer = flowsProducer()) {
            edge(producer, "writes", "checkout", "checkout-svc", "orders");
            edge(producer, "reads", "billing", "billing", "orders");
            edge(producer, "writes", "billing", "billing", "invoices");
            edge(producer, "reads", "email", "email-svc", "invoices");
        }
    }

    @AfterAll
    void tearDown() {
        if (first != null) {
            first.stop();
        }
        if (second != null) {
            second.stop();
        }
    }

    @Test
    void servesTheSameGraphFromBothReplicas() {
        for (var replica : List.of(first, second)) {
            eventually(() -> {
                var graphResp = get(replica, "/flows/graph?window=1h");
                assertThat(graphResp).hasStatusCode(200);
                assertThatJson(graphResp.body()).inPath("nodes").isArray().hasSize(5);
                // four written edges and the inferred lineage orders -> invoices
                assertThatJson(graphResp.body()).inPath("edges").isArray().hasSize(5);
            });
        }
    }

    @Test
    void servesATopicsImpactFromBothReplicas() {
        for (var replica : List.of(first, second)) {
            eventually(() -> {
                var flowsResp = get(replica, "/topics/orders/flows?window=1h&hops=1");
                assertThat(flowsResp).hasStatusCode(200);
                assertThatJson(flowsResp.body()).inPath("impact.readers").isEqualTo(1);
                assertThatJson(flowsResp.body()).inPath("impact.writers").isEqualTo(1);
                assertThatJson(flowsResp.body()).inPath("impact.downstream").isArray()
                        .contains(json("[\"app:default:billing:billing\",\"topic:default:invoices\",\"app:default:email:email-svc\"]"));
            });
        }
    }

    @Test
    void servesTheSummaryFromBothReplicas() throws Exception {
        for (var replica : List.of(first, second)) {
            eventually(() -> {
                // empty lists mean nothing until the replica has read the edges
                assertThatJson(get(replica, "/flows/graph?window=1h").body()).inPath("edges").isArray().hasSize(5);
                var summaryResp = get(replica, "/flows/summary?window=1h");
                assertThat(summaryResp).hasStatusCode(200);
                assertThatJson(summaryResp.body()).inPath("topicsWithoutReader").isArray().isEmpty();
                assertThatJson(summaryResp.body()).inPath("topicsWithoutWriter").isArray().isEmpty();
            });
        }
    }

    @Test
    void isNotFoundOnBothReplicasWhileTheModuleIsOff() throws Exception {
        try {
            // when
            switchDataFlows(false);

            // then
            for (var replica : List.of(first, second)) {
                for (var path : List.of("/flows/graph", "/flows/summary", "/topics/orders/flows")) {
                    eventually(() -> assertThat(get(replica, path)).hasStatusCode(404));
                }
                assertThat(get(replica, "/flows/settings")).hasStatusCode(200);
            }
        } finally {
            switchDataFlows(true);
        }
    }

    private static void eventually(ThrowingRunnable assertion) {
        Awaitility.await()
                .atMost(Duration.ofSeconds(30))
                .pollInterval(Duration.ofMillis(500))
                .untilAsserted(assertion);
    }

    private static void edge(KafkaProducer<String, String> producer, String kind, String principal, String app, String topic)
            throws Exception {
        var key = """
                {"t":"edge","vc":"default","kind":"%s","principal":"%s","app":"%s","topic":"%s"}"""
                .formatted(kind, principal, app, topic);
        var seen = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        var value = """
                {"firstSeen":"%s","lastSeen":"%s","physical":"%s","clientIds":["%s-1"],"hosts":1,"v":1}"""
                .formatted(seen, seen, topic, app);
        producer.send(new ProducerRecord<>(FLOWS_TOPIC, key, value)).get(10, TimeUnit.SECONDS);
    }

    private static KafkaProducer<String, String> flowsProducer() {
        return new KafkaProducer<>(Map.of(
                BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class));
    }

    private HttpResponse<String> get(KafkaGateway replica, String path) throws Exception {
        var request = HttpRequest.newBuilder(uri(replica, path)).GET().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private void switchDataFlows(boolean enabled) throws Exception {
        var request = HttpRequest.newBuilder(uri(first, "/modules/data-flows?consistency=applied"))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString("{\"enabled\":" + enabled + "}"))
                .build();
        assertThat(http.send(request, HttpResponse.BodyHandlers.ofString())).hasStatusCode(200);
    }

    private static URI uri(KafkaGateway replica, String path) {
        return URI.create("http://127.0.0.1:" + replica.adminBoundPort() + path);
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
