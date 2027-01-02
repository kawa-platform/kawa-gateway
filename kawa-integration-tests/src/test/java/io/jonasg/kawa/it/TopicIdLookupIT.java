package io.jonasg.kawa.it;

import io.jonasg.kawa.config.AclConfig;
import io.jonasg.kawa.config.AuthConfig;
import io.jonasg.kawa.config.GroupConfig;
import io.jonasg.kawa.config.RbacConfig;
import io.jonasg.kawa.config.ResourceConfig;
import io.jonasg.kawa.config.RoleConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.resource.ResourceType;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.jonasg.kawa.it.TopicIdLookups.assertAnsweredAsUnknown;
import static io.jonasg.kawa.it.TopicIdLookups.assertGatewayIsOnlyBroker;
import static io.jonasg.kawa.it.TopicIdLookups.entry;
import static io.jonasg.kawa.it.TopicIdLookups.lookUp;
import static io.jonasg.kawa.it.TopicIdLookups.topicId;
import static io.jonasg.kawa.test.KawaAssertions.assertThat;

class TopicIdLookupIT extends GatewayTestSupport {

    private static final String LIMITED_USER = "limited";
    private static final String LIMITED_PASSWORD = "limited-secret";
    private static final String ALLOWED_TOPIC = "allowed-orders";
    private static final String DENIED_TOPIC = "denied-orders";

    @Override
    protected List<NewTopic> initialTopics() {
        return List.of(
                new NewTopic(ALLOWED_TOPIC, 1, (short) 1),
                new NewTopic(DENIED_TOPIC, 1, (short) 1));
    }

    @Override
    protected AuthConfig authConfig() {
        return new AuthConfig(
                Set.of("PLAIN"),
                Map.of(
                        DEFAULT_PRINCIPAL, client("PLAIN", DEFAULT_PASSWORD),
                        LIMITED_USER, client("PLAIN", LIMITED_PASSWORD)));
    }

    @Override
    protected RbacConfig rbacConfig() {
        var describeAllowedTopic = new RoleConfig(List.of(
                new AclConfig(new ResourceConfig(ResourceType.TOPIC, ALLOWED_TOPIC), AclOperation.DESCRIBE)));
        return super.rbacConfig()
                .upsertRole("describe-allowed-topic", describeAllowedTopic)
                .upsertGroup("limited-users", new GroupConfig(List.of(LIMITED_USER), List.of("describe-allowed-topic")));
    }

    @Test
    void answersAnUnknownTopicIdWithTheGatewayAsOnlyBroker() throws IOException {
        // given
        Uuid unknownId = Uuid.randomUuid();

        // when
        MetadataResponseData response;
        try (var connection = RawKafkaConnection.authenticated(gatewayBootstrap)) {
            response = lookUp(connection, unknownId);
        }

        // then
        assertGatewayIsOnlyBroker(response);
        assertThat(response.topics())
                .withFailMessage(() -> "The client did not get exactly one topic entry for the id it sent: " + response.topics())
                .singleElement()
                .satisfies(topic -> assertAnsweredAsUnknown(topic, unknownId));
    }

    @Test
    void answersATopicIdTheClientMayNotDescribeLikeAnUnknownOne() throws IOException {
        // given
        Uuid deniedId = topicId(DENIED_TOPIC);
        Uuid unknownId = Uuid.randomUuid();

        // when
        MetadataResponseData denied;
        MetadataResponseData unknown;
        try (var connection = RawKafkaConnection.authenticated(gatewayBootstrap, LIMITED_USER, LIMITED_PASSWORD)) {
            denied = lookUp(connection, deniedId);
            unknown = lookUp(connection, unknownId);
        }

        // then
        assertThat(denied.topics())
                .withFailMessage(() -> "The client did not get exactly one topic entry for the denied id it sent: " + denied.topics())
                .singleElement()
                .satisfies(topic -> assertAnsweredAsUnknown(topic, deniedId));
        assertGatewayIsOnlyBroker(denied);
        MetadataResponseData expected = unknown.duplicate();
        expected.topics().forEach(topic -> topic.setTopicId(deniedId));
        assertThat(denied)
                .withFailMessage(() -> "The client can tell the denied topic id from an unknown one. Denied: " + denied
                        + ", unknown: " + unknown)
                .isEqualTo(expected);
    }

    @Test
    void answersEachTopicIdOfARequestWithAllowedDeniedAndUnknownIds() throws IOException {
        // given
        Uuid allowedId = topicId(ALLOWED_TOPIC);
        Uuid deniedId = topicId(DENIED_TOPIC);
        Uuid unknownId = Uuid.randomUuid();

        // when
        MetadataResponseData response;
        MetadataResponseData next;
        try (var connection = RawKafkaConnection.authenticated(gatewayBootstrap, LIMITED_USER, LIMITED_PASSWORD)) {
            response = lookUp(connection, allowedId, deniedId, unknownId);
            next = lookUp(connection, allowedId);
        }

        // then
        assertThat(response.topics())
                .extracting(MetadataResponseData.MetadataResponseTopic::topicId)
                .withFailMessage(() -> "The client did not get exactly one answer per id it sent (allowed " + allowedId
                        + ", denied " + deniedId + ", unknown " + unknownId + "): " + response.topics())
                .containsExactlyInAnyOrder(allowedId, deniedId, unknownId);
        assertAnsweredWithTheAllowedTopic(entry(response, allowedId), allowedId);
        assertAnsweredAsUnknown(entry(response, deniedId), deniedId);
        assertAnsweredAsUnknown(entry(response, unknownId), unknownId);
        assertThat(next.topics())
                .withFailMessage(() -> "The client did not get an answer to its next request on the connection: " + next.topics())
                .singleElement()
                .satisfies(topic -> assertAnsweredWithTheAllowedTopic(topic, allowedId));
    }

    private static void assertAnsweredWithTheAllowedTopic(MetadataResponseData.MetadataResponseTopic topic, Uuid sentId) {
        assertThat(Errors.forCode(topic.errorCode()))
                .withFailMessage(() -> "The client was not answered without an error for the allowed id: " + topic)
                .isEqualTo(Errors.NONE);
        assertThat(topic.name())
                .withFailMessage(() -> "The client was not given the name of the allowed topic: " + topic)
                .isEqualTo(ALLOWED_TOPIC);
        assertThat(topic.topicId())
                .withFailMessage(() -> "The client did not get back the topic id it sent, " + sentId + ": " + topic)
                .isEqualTo(sentId);
        assertThat(topic.partitions())
                .extracting(MetadataResponseData.MetadataResponsePartition::partitionIndex)
                .withFailMessage(() -> "The client was not given the partition of the allowed topic: " + topic)
                .containsExactly(0);
    }
}
