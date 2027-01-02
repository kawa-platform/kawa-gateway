package io.jonasg.kawa.it;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.requests.MetadataResponse;
import org.awaitility.Awaitility;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;

/// What the integration tests that look topics up by id share.
final class TopicIdLookups {

    private TopicIdLookups() {
    }

    /// The id the broker gave `topic`, once the broker knows the topic.
    static Uuid topicId(String topic) {
        return Awaitility.await("topic id of " + topic)
                .atMost(Duration.ofSeconds(30))
                .ignoreExceptions()
                .until(() -> GatewayTestSupport.brokerAdmin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).topicId(), Objects::nonNull);
    }

    /// Asks for the given topic ids in one Metadata v12 request, the way the Java client does: with an empty name.
    static MetadataResponseData lookUp(RawKafkaConnection connection, Uuid... topicIds) throws IOException {
        var topics = Arrays.stream(topicIds)
                .map(id -> new MetadataRequestData.MetadataRequestTopic().setTopicId(id).setName(""))
                .toList();
        var request = new MetadataRequest.Builder(new MetadataRequestData()
                .setTopics(topics)
                .setAllowAutoTopicCreation(false))
                .build((short) 12);
        return ((MetadataResponse) connection.send(request)).data();
    }

    static MetadataResponseData.MetadataResponseTopic entry(MetadataResponseData response, Uuid topicId) {
        return response.topics().stream()
                .filter(topic -> topic.topicId().equals(topicId))
                .findFirst()
                .orElseThrow();
    }

    static void assertGatewayIsOnlyBroker(MetadataResponseData response) {
        assertThat(response.brokers())
                .extracting(broker -> broker.host() + ":" + broker.port())
                .withFailMessage(() -> "The client was not given the gateway " + GatewayTestSupport.gatewayBootstrap
                        + " as the only broker, but: " + response.brokers())
                .containsExactly(GatewayTestSupport.gatewayBootstrap);
    }

    static void assertAnsweredAsUnknown(MetadataResponseData.MetadataResponseTopic topic, Uuid sentId) {
        assertThat(Errors.forCode(topic.errorCode()))
                .withFailMessage(() -> "The client was not answered with UNKNOWN_TOPIC_ID: " + topic)
                .isEqualTo(Errors.UNKNOWN_TOPIC_ID);
        assertThat(topic.name())
                .withFailMessage(() -> "The client was answered with a name: " + topic)
                .isNull();
        assertThat(topic.topicId())
                .withFailMessage(() -> "The client did not get back the topic id it sent, " + sentId + ": " + topic)
                .isEqualTo(sentId);
        assertThat(topic.partitions())
                .withFailMessage(() -> "The client was answered with partitions: " + topic)
                .isEmpty();
    }
}
