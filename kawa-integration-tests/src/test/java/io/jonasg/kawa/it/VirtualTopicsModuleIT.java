package io.jonasg.kawa.it;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.GroupProtocol;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.SubscriptionPattern;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;

import java.net.http.HttpRequest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_OFFSET_RESET_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_ID_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_PROTOCOL_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG;

/// The virtual-topics module switched off and on at runtime through the admin API: while it is on
/// (and no RBAC restricts it) clients see both a physical topic and its virtual topics, while it is off
/// they see only the cluster's physical topics, and they still reach every broker through the gateway.
class VirtualTopicsModuleIT extends AdminHTTPTestSupport {

    @Override
    protected Map<String, String> virtualTopics() {
        return Map.of("orders", "orders-v2");
    }

    @Override
    protected List<NewTopic> initialTopics() {
        return List.of(new NewTopic("orders-v2", 1, (short) 1));
    }

    @Test
    void showsPhysicalTopicsWhileVirtualTopicsAreSwitchedOff() throws Exception {
        // given
        assertThat(topicNames())
                .withFailMessage(() -> "expected both virtual topic 'orders' and physical topic 'orders-v2' while the module is on")
                .contains("orders", "orders-v2");

        // when
        switchVirtualTopics(false);

        // then
        Set<String> whileOff = topicNames();
        assertThat(whileOff)
                .withFailMessage(() -> "expected the physical topic 'orders-v2' only while the module is off: " + whileOff)
                .contains("orders-v2")
                .doesNotContain("orders");
        int leaderPort = gatewayAdmin.describeTopics(List.of("orders-v2")).allTopicNames().get(30, TimeUnit.SECONDS)
                .get("orders-v2").partitions().getFirst().leader().port();
        assertThat(leaderPort)
                .withFailMessage(() -> "the leader of 'orders-v2' points at port " + leaderPort
                        + " instead of the gateway's " + gateway.boundPort() + " while virtual topics are off")
                .isEqualTo(gateway.boundPort());

        // and when
        switchVirtualTopics(true);

        // then
        Set<String> whileOn = topicNames();
        assertThat(whileOn)
                .withFailMessage(() -> "expected both 'orders' and 'orders-v2' again after switching the module back on: " + whileOn)
                .contains("orders", "orders-v2");
    }

    @Test
    void deliversRecordsToASubscriptionPatternWhileVirtualTopicsAreSwitchedOff() throws Exception {
        // given
        switchVirtualTopics(false);
        Properties props = saslProps(gatewayBootstrap);
        props.put(GROUP_ID_CONFIG, "virtual-topics-off-" + UUID.randomUUID());
        props.put(GROUP_PROTOCOL_CONFIG, GroupProtocol.CONSUMER.name());
        props.put(AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        try (var consumer = new KafkaConsumer<String, String>(props)) {
            String value = UUID.randomUUID().toString();
            gatewayProducer.send(new ProducerRecord<>("orders-v2", value)).get(30, TimeUnit.SECONDS);
            List<String> received = new ArrayList<>();

            // when
            consumer.subscribe(new SubscriptionPattern("orders-v.*"));

            // then
            eventually(() -> {
                consumer.poll(Duration.ofMillis(200)).forEach(record -> received.add(record.value()));
                assertThat(received)
                        .withFailMessage(() -> "The record of 'orders-v2' was not delivered to the SubscriptionPattern: " + received)
                        .contains(value);
            });
        } finally {
            switchVirtualTopics(true);
        }
    }

    private Set<String> topicNames() throws Exception {
        return gatewayAdmin.listTopics().names().get(30, TimeUnit.SECONDS);
    }

    private void switchVirtualTopics(boolean enabled) throws Exception {
        var response = httpExec(reqBuilder("/modules/virtual-topics?consistency=applied")
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString("{\"enabled\":" + enabled + "}"))
                .build());
        assertThat(response).hasStatusCode(200);
    }
}
