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
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.resource.PatternType;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static net.javacrumbs.jsonunit.assertj.JsonAssertions.assertThatJson;
import static net.javacrumbs.jsonunit.assertj.JsonAssertions.json;
import static org.apache.kafka.clients.CommonClientConfigs.SECURITY_PROTOCOL_CONFIG;

/// What clients do through one gateway replica reaches the flows topic without anyone writing to it, is served by
/// every replica, and stays there when that replica shuts down.
@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class DataFlowsFlushIT {

    private static final String CONFIG_TOPIC = "__kawa";
    private static final String FLOWS_TOPIC = "__kawa_flows";
    private static final String TOPIC = "flush-orders";
    private static final String GROUP = "flush-analytics";
    private static final String CLIENT = "client";
    private static final String CLIENT_PASSWORD = "client-secret";

    private static final String WRITES = "\"vc\":\"default\",\"kind\":\"writes\",\"principal\":\"client\","
            + "\"app\":\"checkout-svc\",\"topic\":\"flush-orders\"}";
    private static final String READS = "\"vc\":\"default\",\"kind\":\"reads\",\"principal\":\"client\","
            + "\"app\":\"analytics-svc\",\"topic\":\"flush-orders\",\"group\":\"flush-analytics\"}";

    @Container
    static KafkaContainer kafka = new KafkaContainer(KafkaImage.KAFKA_NATIVE);

    private final HttpClient http = HttpClient.newHttpClient();
    private KafkaGateway first;
    private KafkaGateway second;

    @BeforeAll
    void setUp() throws Exception {
        try (var admin = AdminClient.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(
                    new NewTopic(CONFIG_TOPIC, 1, (short) 1).configs(Map.of("cleanup.policy", "compact")),
                    new NewTopic(TOPIC, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
        }
        writeConfigSnapshot();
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
    void servesOnEveryReplicaWhatClientsDidThroughOneAndKeepsItWhenItShutsDown() throws Exception {
        // when
        produceAndConsume(first);

        // then
        Awaitility.await("the edge records of both clients")
                .atMost(Duration.ofSeconds(90))
                .pollInterval(Duration.ofSeconds(2))
                .untilAsserted(() -> {
                    var records = flowsTopic();
                    assertThat(records).containsKeys("{\"t\":\"edge\"," + WRITES, "{\"t\":\"edge\"," + READS);
                    assertThat(records.keySet()).allSatisfy(key -> assertThat(key).startsWith("{\"t\":\"edge\","));
                });
        for (var replica : List.of(first, second)) {
            Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                var graphResp = get(replica, "/flows/graph");
                assertThat(graphResp).hasStatusCode(200);
                assertThatJson(graphResp.body()).inPath("edges").isArray()
                        .anySatisfy(edge -> assertThatJson(edge).node("from").isEqualTo("app:default:client:checkout-svc"))
                        .anySatisfy(edge -> assertThatJson(edge).node("to").isEqualTo("app:default:client:analytics-svc"));
                assertThatJson(graphResp.body()).inPath("nodes[*].id").isArray()
                        .contains(json("\"topic:default:flush-orders\""));
            });
        }
        var metrics = get(first, "/metrics").body();
        assertThat(metrics).contains("kawa_flows_edges", "kawa_flows_dropped_total", "kawa_flows_flush_errors_total");
        assertThat(metrics.lines().filter(line -> line.startsWith("kawa_flows_")))
                .noneMatch(line -> line.contains("app=") || line.contains("application=") || line.contains("principal="));

        // when
        first.stop();
        first = null;

        // then
        var records = flowsTopic();
        assertThat(records.keySet()).allSatisfy(key -> assertThat(key).startsWith("{\"t\":\"edge\","));
        assertThat(records.get("{\"t\":\"edge\"," + WRITES)).isNotNull();
    }

    private void produceAndConsume(KafkaGateway replica) throws Exception {
        var producerProps = clientProps(replica, "checkout-svc");
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(producerProps)) {
            producer.send(new ProducerRecord<>(TOPIC, "value")).get(30, TimeUnit.SECONDS);
        }
        var consumerProps = clientProps(replica, "analytics-svc");
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        try (var consumer = new KafkaConsumer<String, String>(consumerProps)) {
            consumer.subscribe(List.of(TOPIC));
            Awaitility.await("the record to be read").atMost(Duration.ofSeconds(60)).pollInSameThread()
                    .until(() -> consumer.poll(Duration.ofMillis(200)).count() > 0);
        }
    }

    /// The latest value of every key of the flows topic, `null` for a tombstoned one.
    private Map<String, String> flowsTopic() {
        var partition = new TopicPartition(FLOWS_TOPIC, 0);
        try (var consumer = new KafkaConsumer<String, String>(Map.of(
                "bootstrap.servers", kafka.getBootstrapServers(),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class))) {
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            long end = consumer.endOffsets(List.of(partition)).get(partition);
            var latest = new LinkedHashMap<String, String>();
            Awaitility.await().atMost(Duration.ofSeconds(30)).pollInSameThread().until(() -> {
                consumer.poll(Duration.ofMillis(200)).forEach(record -> latest.put(record.key(), record.value()));
                return consumer.position(partition) >= end;
            });
            return latest;
        }
    }

    private HttpResponse<String> get(KafkaGateway replica, String path) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + replica.adminBoundPort() + path)).build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static Properties clientProps(KafkaGateway replica, String clientId) {
        var props = new Properties();
        props.put("bootstrap.servers", "localhost:" + replica.boundPort());
        props.put("client.id", clientId);
        props.put(SECURITY_PROTOCOL_CONFIG, "SASL_PLAINTEXT");
        props.put(SaslConfigs.SASL_MECHANISM, "PLAIN");
        props.put(SaslConfigs.SASL_JAAS_CONFIG, "org.apache.kafka.common.security.plain.PlainLoginModule required "
                + "username=\"" + CLIENT + "\" password=\"" + CLIENT_PASSWORD + "\";");
        return props;
    }

    /// One PLAIN client with access to everything, and data flows switched on.
    private void writeConfigSnapshot() throws Exception {
        var auth = new AuthConfig(Set.of("PLAIN"),
                Map.of(CLIENT, new ClientConfig("PLAIN", HashedPassword.fromPlaintext(Mechanism.PLAIN, CLIENT_PASSWORD))));
        var allowAll = new RoleConfig(List.of(
                new AclConfig(new ResourceConfig(ResourceType.TOPIC, "", PatternType.PREFIXED), AclOperation.ALL),
                new AclConfig(new ResourceConfig(ResourceType.GROUP, "", PatternType.PREFIXED), AclOperation.ALL),
                new AclConfig(new ResourceConfig(ResourceType.CLUSTER, null), AclOperation.ALL)));
        var rbac = new RbacConfig(Map.of("allow-all", allowAll),
                Map.of("clients", new GroupConfig(List.of(CLIENT), List.of("allow-all"))));
        var config = new DynamicConfig(Map.of(), auth, rbac, null)
                .upsertModule(new ModuleConfig(ModuleId.DATA_FLOWS, true));
        try (var producer = new KafkaProducer<String, String>(Map.of(
                "bootstrap.servers", kafka.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class))) {
            producer.send(new ProducerRecord<>(CONFIG_TOPIC, "config", JsonMapper.builder().build().writeValueAsString(config)))
                    .get(30, TimeUnit.SECONDS);
        }
    }

    private KafkaGateway startReplica() throws Exception {
        var gateway = new KafkaGateway(new BootstrapConfig(
                List.of(new ListenerConfig("127.0.0.1", 0)),
                Map.of("default", new ClusterConfig(List.of(kafka.getBootstrapServers()))),
                new AdvertisedListener(1, "localhost", 0),
                null,
                new AdminConfig(true, "127.0.0.1", 0, null, AdminAuthConfig.none()),
                CONFIG_TOPIC));
        gateway.start();
        return gateway;
    }
}
