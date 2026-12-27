package io.jonasg.kawa.it;

import io.jonasg.kawa.config.ModuleConfig;
import io.jonasg.kawa.config.ModuleId;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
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
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static net.javacrumbs.jsonunit.assertj.JsonAssertions.assertThatJson;
import static org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_OFFSET_RESET_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_ID_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.CLIENT_ID_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.TRANSACTIONAL_ID_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG;

/// Transactions of real clients through the gateway give exact lineage in the flow graph.
///
/// Only the classic transaction protocol is covered: the gateway's ApiVersions response advertises no
/// `transaction.version` feature, so a client behind it never switches to version 2, whatever the broker runs.
class DataFlowsLineageIT extends GatewayTestSupport {

    private final HttpClient http = HttpClient.newHttpClient();

    @Override
    protected List<ModuleConfig> modules() {
        return List.of(new ModuleConfig(ModuleId.DATA_FLOWS, true));
    }

    @Override
    protected List<NewTopic> initialTopics() {
        return List.of("orders", "invoices", "events", "shipments", "parcels", "eu-payments-v1", "ledger-v1", "refunds",
                        "receipts")
                .stream()
                .map(name -> new NewTopic(name, 1, (short) 1))
                .toList();
    }

    @Override
    protected Map<String, String> virtualTopics() {
        return Map.of("payments", "eu-payments-v1", "ledger", "ledger-v1");
    }

    @Test
    void showsTheLineageOfTransactionsInTheGraph() throws Exception {
        // given: a transactional producer that commits no offsets
        try (var producer = transactionalProducer("audit", "audit-tx")) {
            producer.beginTransaction();
            producer.send(new ProducerRecord<>("events", "value")).get(30, TimeUnit.SECONDS);
            producer.commitTransaction();
        }

        // when: billing reads orders and writes invoices in one transaction
        readProcessWrite("billing", "billing-tx", "orders", "invoices");
        // and: several tasks of one application, each with its own transactional.id
        for (int task = 0; task < 3; task++) {
            commitOffsetAndWrite("shipping-" + task, "shipping-0_" + task, "shipping", "shipments", "parcels");
        }
        // and: a virtual topic on either side
        commitOffsetAndWrite("reconciliation", "reconciliation-tx", "reconciliation", "payments", "receipts");
        commitOffsetAndWrite("bookkeeping", "bookkeeping-tx", "bookkeeping", "refunds", "ledger");

        // then
        Awaitility.await("the lineage edges to be flushed")
                .atMost(Duration.ofSeconds(90))
                .pollInterval(Duration.ofSeconds(2))
                .untilAsserted(() -> {
                    var graph = graph();
                    assertLineage(graph, "orders", "invoices", "billing");
                    assertLineage(graph, "shipments", "parcels", "shipping");
                    assertLineage(graph, "payments", "receipts", "reconciliation");
                    assertLineage(graph, "refunds", "ledger", "bookkeeping");
                    assertThat(JsonMapper.builder().build().readTree(graph).get("edges").valueStream()
                            .filter(edge -> "lineage".equals(edge.get("kind").stringValue())))
                            .hasSize(4);
                    assertThatJson(graph).inPath("edges").isArray()
                            .anySatisfy(edge -> {
                                assertThatJson(edge).node("from").isString().isEqualTo("app:default:gateway-it:audit");
                                assertThatJson(edge).node("to").isString().isEqualTo("topic:default:events");
                                assertThatJson(edge).node("kind").isString().isEqualTo("writes");
                            });
                });
    }

    private static void assertLineage(String graph, String from, String to, String application) {
        assertThatJson(graph).inPath("edges").isArray()
                .anySatisfy(edge -> {
                    assertThatJson(edge).node("from").isString().isEqualTo("topic:default:" + from);
                    assertThatJson(edge).node("to").isString().isEqualTo("topic:default:" + to);
                    assertThatJson(edge).node("kind").isString().isEqualTo("lineage");
                    assertThatJson(edge).node("basis").isString().isEqualTo("transaction");
                    assertThatJson(edge).node("via").isString().isEqualTo("app:default:gateway-it:" + application);
                });
    }

    /// A consume-transform-produce loop as an application writes it: consumer and producer both on the gateway.
    private void readProcessWrite(String application, String transactionalId, String from, String to) throws Exception {
        gatewayProducer.send(new ProducerRecord<>(from, "value")).get(30, TimeUnit.SECONDS);
        var props = saslProps(gatewayBootstrap);
        props.put(CLIENT_ID_CONFIG, application);
        props.put(GROUP_ID_CONFIG, application);
        props.put(AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put("enable.auto.commit", false);
        props.put(KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        try (var consumer = new KafkaConsumer<String, String>(props);
             var producer = transactionalProducer(application, transactionalId)) {
            consumer.subscribe(List.of(from));
            ConsumerRecords<String, String> records = Awaitility.await("a record of " + from)
                    .atMost(Duration.ofSeconds(60))
                    .pollInSameThread()
                    .until(() -> consumer.poll(Duration.ofMillis(200)), polled -> !polled.isEmpty());
            producer.beginTransaction();
            for (var record : records) {
                producer.send(new ProducerRecord<>(to, record.value())).get(30, TimeUnit.SECONDS);
            }
            var partition = new TopicPartition(from, 0);
            producer.sendOffsetsToTransaction(Map.of(partition, new OffsetAndMetadata(consumer.position(partition))),
                    consumer.groupMetadata());
            producer.commitTransaction();
        }
    }

    private void commitOffsetAndWrite(String clientId, String transactionalId, String group, String from, String to)
            throws Exception {
        try (var producer = transactionalProducer(clientId, transactionalId)) {
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(to, "value")).get(30, TimeUnit.SECONDS);
            producer.sendOffsetsToTransaction(Map.of(new TopicPartition(from, 0), new OffsetAndMetadata(1)),
                    new ConsumerGroupMetadata(group));
            producer.commitTransaction();
        }
    }

    private static KafkaProducer<String, String> transactionalProducer(String clientId, String transactionalId) {
        Properties props = saslProps(gatewayBootstrap);
        props.put(CLIENT_ID_CONFIG, clientId);
        props.put(TRANSACTIONAL_ID_CONFIG, transactionalId);
        props.put(KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        var producer = new KafkaProducer<String, String>(props);
        producer.initTransactions();
        return producer;
    }

    private String graph() throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + gateway.adminBoundPort() + "/flows/graph"))
                .build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response).hasStatusCode(200);
        return response.body();
    }
}
