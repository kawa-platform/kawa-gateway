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
import org.awaitility.Awaitility;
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
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static net.javacrumbs.jsonunit.assertj.JsonAssertions.assertThatJson;
import static org.apache.kafka.clients.CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG;
import static io.jonasg.kawa.test.KawaAssertions.assertThat;

/// Two gateway replicas sharing one config topic: switching data-flows on, or changing its retention, on one
/// replica takes effect on the other without a restart.
@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class DataFlowsModuleReplicasIT {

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
        }
        first = startReplica();
        second = startReplica();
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
    void reportsTheModuleSwitchedOnAndItsRetentionOnTheOtherReplica() throws Exception {
        // when
        var putModuleResp = send(first, "PUT", "/modules/data-flows?consistency=applied", "{\"enabled\":true}");
        var putSettingsResp = send(first, "PUT", "/flows/settings?consistency=applied", "{\"retention\":\"7d\"}");

        // then
        assertThat(putModuleResp.statusCode()).isEqualTo(200);
        assertThat(putSettingsResp.statusCode()).isEqualTo(200);
        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThatJson(send(second, "GET", "/modules/data-flows", null).body()).isEqualTo("""
                    {"id":"data-flows","enabled":true,"available":true}
                    """);
            assertThatJson(send(second, "GET", "/flows/settings", null).body()).isEqualTo("""
                    {"retention":"7d"}
                    """);
        });
        try (var admin = AdminClient.create(Map.of(BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                    assertThat(admin.listTopics().names().get(10, TimeUnit.SECONDS))
                            .withFailMessage(() -> "the flows topic was not created")
                            .contains(FLOWS_TOPIC));
        }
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

    private HttpResponse<String> send(KafkaGateway replica, String method, String path, String body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + replica.adminBoundPort() + path))
                .header("Content-Type", "application/json")
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
