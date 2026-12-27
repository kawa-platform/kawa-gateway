package io.jonasg.kawa.it;

import io.jonasg.kawa.config.ListenerConfig;
import io.jonasg.kawa.config.ModuleConfig;
import io.jonasg.kawa.config.ModuleId;
import io.jonasg.kawa.server.KafkaGateway;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_OFFSET_RESET_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_ID_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_PROTOCOL_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.CLIENT_ID_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.TRANSACTIONAL_ID_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG;
import static org.assertj.core.api.Assertions.tuple;

/// A read-process-write application that keeps running while the gateway restarts: its classic consumer does not
/// rejoin, and commits only through its transactional producer.
class DataFlowsRestartIT extends GatewayTestSupport {

    private static final String INPUT = "inventory.delivery.received";
    private static final String OUTPUT = "inventory.stock.updated";
    private static final String AFTER_RESTART = "inventory.restart.marker";
    private static final String APPLICATION = "stock-keeper-app";

    private final HttpClient http = HttpClient.newHttpClient();

    @Override
    protected List<ModuleConfig> modules() {
        return List.of(new ModuleConfig(ModuleId.DATA_FLOWS, true));
    }

    @Override
    protected List<NewTopic> initialTopics() {
        return List.of(INPUT, OUTPUT, AFTER_RESTART).stream()
                .map(name -> new NewTopic(name, 1, (short) 1))
                .toList();
    }

    @Test
    void showsTheReadOfAConsumerThatDoesNotRejoinOnlyWithItsGroup() throws Exception {
        var assignments = new AtomicInteger();
        try (var consumer = consumer(); var producer = producer()) {
            consumer.subscribe(List.of(INPUT), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    // nothing to release
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    assignments.incrementAndGet();
                }
            });

            // given: the flushed graph knows the read and its group
            readProcessWrite(consumer, producer, OUTPUT);
            awaitGraph("the read before the restart", graph -> assertThat(reads(graph))
                    .extracting(edge -> edge.path("group").stringValue(null))
                    .containsExactly("stock-keeper"));

            // when: the gateway restarts on the same port while the application keeps running
            int port = gateway.boundPort();
            gateway.stop();
            awaitFree(port);
            gateway = new KafkaGateway(bootstrapConfig(new ListenerConfig("127.0.0.1", port)));
            gateway.start();
            readProcessWrite(consumer, producer, AFTER_RESTART);

            // then: the write to the marker topic is flushed together with the reads seen since the restart
            assertThat(assignments).hasValue(1);
            awaitGraph("the traffic after the restart", graph -> assertThat(graph.get("edges").valueStream())
                    .extracting(edge -> edge.get("to").stringValue())
                    .contains("topic:default:" + AFTER_RESTART));
            Awaitility.await("the read to stay under its group only")
                    .during(Duration.ofSeconds(5))
                    .atMost(Duration.ofSeconds(10))
                    .untilAsserted(() -> assertThat(reads(graph()))
                            .extracting(edge -> edge.get("to").stringValue(), edge -> edge.path("group").stringValue(null))
                            .containsExactly(tuple("app:default:gateway-it:" + APPLICATION, "stock-keeper")));
        }
    }

    /// Stopping returns before the listener's socket is closed.
    private static void awaitFree(int port) {
        Awaitility.await("port " + port + " to be free").atMost(Duration.ofSeconds(30)).until(() -> {
            try (var socket = new ServerSocket()) {
                socket.bind(new InetSocketAddress("127.0.0.1", port));
                return true;
            } catch (IOException e) {
                return false;
            }
        });
    }

    private void readProcessWrite(KafkaConsumer<String, String> consumer, KafkaProducer<String, String> producer,
            String output) throws Exception {
        gatewayProducer.send(new ProducerRecord<>(INPUT, "value")).get(60, TimeUnit.SECONDS);
        ConsumerRecords<String, String> records = Awaitility.await("a record of " + INPUT)
                .atMost(Duration.ofSeconds(60))
                .pollInSameThread()
                .until(() -> consumer.poll(Duration.ofMillis(200)), polled -> !polled.isEmpty());
        producer.beginTransaction();
        for (var record : records) {
            producer.send(new ProducerRecord<>(output, record.value())).get(30, TimeUnit.SECONDS);
        }
        var partition = new TopicPartition(INPUT, 0);
        producer.sendOffsetsToTransaction(Map.of(partition, new OffsetAndMetadata(consumer.position(partition))),
                consumer.groupMetadata());
        producer.commitTransaction();
    }

    private static KafkaConsumer<String, String> consumer() {
        Properties props = saslProps(gatewayBootstrap);
        props.put(CLIENT_ID_CONFIG, APPLICATION);
        props.put(GROUP_ID_CONFIG, "stock-keeper");
        props.put(GROUP_PROTOCOL_CONFIG, "classic");
        props.put(AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return new KafkaConsumer<>(props);
    }

    private static KafkaProducer<String, String> producer() {
        Properties props = saslProps(gatewayBootstrap);
        props.put(CLIENT_ID_CONFIG, "stock-keeper-tx-producer");
        props.put(TRANSACTIONAL_ID_CONFIG, "stock-keeper-tx");
        props.put(KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        var producer = new KafkaProducer<String, String>(props);
        producer.initTransactions();
        return producer;
    }

    private static List<JsonNode> reads(JsonNode graph) {
        return graph.get("edges").valueStream()
                .filter(edge -> "reads".equals(edge.get("kind").stringValue()))
                .filter(edge -> ("topic:default:" + INPUT).equals(edge.get("from").stringValue()))
                .toList();
    }

    /// Waits past the flush, which runs every 30 s.
    private void awaitGraph(String description, ThrowingConsumer assertion) {
        Awaitility.await(description)
                .atMost(Duration.ofSeconds(90))
                .pollInterval(Duration.ofSeconds(2))
                .untilAsserted(() -> assertion.accept(graph()));
    }

    private JsonNode graph() throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + gateway.adminBoundPort() + "/flows/graph"))
                .build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response).hasStatusCode(200);
        return JsonMapper.builder().build().readTree(response.body());
    }

    private interface ThrowingConsumer {

        void accept(JsonNode graph) throws Exception;
    }
}
