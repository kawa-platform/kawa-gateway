package io.jonasg.kawa.it;

import io.jonasg.kawa.config.ModuleConfig;
import io.jonasg.kawa.config.ModuleId;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_OFFSET_RESET_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.CLIENT_ID_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG;

/// Clients with the `client.id`s Kafka Streams and Kafka Connect give theirs show up as one application each.
class DataFlowsStreamsConnectIT extends GatewayTestSupport {

    private static final String REPARTITION = "billing-by-customer-repartition";
    private static final String CHANGELOG = "billing-totals-changelog";
    private static final String BILLING = "app:default:gateway-it:billing";
    private static final String SINK = "app:default:gateway-it:orders-sink";

    private final HttpClient http = HttpClient.newHttpClient();

    @Override
    protected List<ModuleConfig> modules() {
        return List.of(new ModuleConfig(ModuleId.DATA_FLOWS, true));
    }

    @Override
    protected List<NewTopic> initialTopics() {
        return List.of("orders", "invoices", "shipments", REPARTITION, CHANGELOG).stream()
                .map(name -> new NewTopic(name, 1, (short) 1))
                .toList();
    }

    @Test
    void showsOneApplicationPerStreamsApplicationAndConnector() throws Exception {
        // given
        produce("checkout-svc", "orders");

        // when: two Streams instances
        for (var instance : List.of("0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11", "0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a12")) {
            var thread = "billing-" + instance + "-StreamThread-1";
            consume(thread + "-consumer", "orders");
            produce(thread + "-producer", REPARTITION);
            consume(thread + "-consumer", REPARTITION);
            produce(thread + "-producer", CHANGELOG);
            produce(thread + "-producer", "invoices");
        }
        // and: a sink connector with three tasks and a source connector
        for (int task = 0; task < 3; task++) {
            consume("connector-consumer-orders-sink-" + task, "orders");
        }
        produce("connector-producer-orders-source-0", "shipments");

        // then
        Awaitility.await("the applications to be flushed")
                .atMost(Duration.ofSeconds(90))
                .pollInterval(Duration.ofSeconds(2))
                .untilAsserted(() -> {
                    var graph = graph();
                    var nodes = nodes(graph);
                    assertThat(nodes).containsOnlyKeys(BILLING, SINK, "app:default:gateway-it:orders-source",
                            "app:default:gateway-it:checkout-svc", "topic:default:orders", "topic:default:invoices",
                            "topic:default:shipments");
                    assertThat(graph.get("edges").valueStream()
                            .filter(edge -> "lineage".equals(edge.get("kind").asString()))
                            .map(edge -> edge.get("from").asString() + " > " + edge.get("to").asString()))
                            .containsExactly("topic:default:orders > topic:default:invoices");
                });
    }

    private void produce(String clientId, String topic) throws Exception {
        var props = saslProps(gatewayBootstrap);
        props.put(CLIENT_ID_CONFIG, clientId);
        props.put(KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(props)) {
            producer.send(new ProducerRecord<>(topic, "value")).get(30, TimeUnit.SECONDS);
        }
    }

    private void consume(String clientId, String topic) {
        var props = saslProps(gatewayBootstrap);
        props.put(CLIENT_ID_CONFIG, clientId);
        props.put(AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        try (var consumer = new KafkaConsumer<String, String>(props)) {
            var partition = new TopicPartition(topic, 0);
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            Awaitility.await("a record of " + topic)
                    .atMost(Duration.ofSeconds(30))
                    .pollInSameThread()
                    .until(() -> !consumer.poll(Duration.ofMillis(200)).isEmpty());
        }
    }

    private JsonNode graph() throws Exception {
        var request = HttpRequest.newBuilder(
                URI.create("http://127.0.0.1:" + gateway.adminBoundPort() + "/flows/graph")).build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response).hasStatusCode(200);
        return JsonMapper.builder().build().readTree(response.body());
    }

    private static Map<String, JsonNode> nodes(JsonNode graph) {
        return graph.get("nodes").valueStream().collect(Collectors.toMap(node -> node.get("id").asString(), node -> node));
    }
}
