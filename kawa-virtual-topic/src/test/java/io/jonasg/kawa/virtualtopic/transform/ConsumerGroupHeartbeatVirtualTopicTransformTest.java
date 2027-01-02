package io.jonasg.kawa.virtualtopic.transform;

import io.jonasg.kawa.config.VirtualTopicConfig;
import io.jonasg.kawa.core.GatewayContext;
import io.jonasg.kawa.core.cluster.MetadataCache;
import io.jonasg.kawa.core.cluster.MetadataSnapshot;
import io.jonasg.kawa.core.cluster.TopicMetadata;
import io.jonasg.kawa.virtualtopic.ConsumerGroupMemberRegistry;
import io.jonasg.kawa.virtualtopic.VirtualTopicManager;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatRequestData;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatResponseData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/// ConsumerGroupHeartbeat (KIP-848) as the member sees it, and what the broker is sent for it. A new
/// [Gateway] stands for a restarted gateway or another replica: it remembers no member.
class ConsumerGroupHeartbeatVirtualTopicTransformTest {

    private static final Uuid ORDERS_ID = Uuid.randomUuid();
    private static final Uuid PAYMENTS_ID = Uuid.randomUuid();

    private final VirtualTopicManager virtualTopics = new VirtualTopicManager(Map.of(
            "orders-eu", new VirtualTopicConfig("crm.orders")));

    /// One gateway instance: its own member state and metadata cache.
    private final class Gateway {

        private final MetadataCache cluster = new MetadataCache();
        private final AtomicInteger refreshes = new AtomicInteger();
        private final ConsumerGroupHeartbeatVirtualTopicTransform transform = new ConsumerGroupHeartbeatVirtualTopicTransform(
                virtualTopics, new ConsumerGroupMemberRegistry(), cluster, () -> {
                    refreshes.incrementAndGet();
                    return CompletableFuture.completedFuture(null);
                });

        private Gateway() {
            knows(Map.of("crm.orders", ORDERS_ID, "payments", PAYMENTS_ID));
        }

        private void knows(Map<String, Uuid> topics) {
            var metadata = topics.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey,
                    topic -> new TopicMetadata(topic.getKey(), List.of(),
                            new UUID(topic.getValue().getMostSignificantBits(), topic.getValue().getLeastSignificantBits()))));
            cluster.update(MetadataSnapshot.of(metadata, Map.of(), "cluster"));
        }

        /// Sends `request`, which the returned exchange shows as the broker would receive it.
        private Exchange send(ConsumerGroupHeartbeatRequestData request) {
            var context = new GatewayContext("source", 0L, "alice");
            transform.onRequest(context, request);
            return new Exchange(this, context, request);
        }
    }

    private record Exchange(Gateway gateway, GatewayContext context, ConsumerGroupHeartbeatRequestData forwarded) {

        private ConsumerGroupHeartbeatResponseData answer(ConsumerGroupHeartbeatResponseData response) {
            gateway.transform.onResponse(context, response);
            return response;
        }

        /// The error the gateway answered itself with, or `NONE` when the heartbeat goes to the broker.
        private Errors refusal() {
            if (!context.isShortCircuited()) {
                return Errors.NONE;
            }
            return Errors.forCode(((ConsumerGroupHeartbeatResponseData) context.shortCircuitResult().body()).errorCode());
        }
    }

    private static ConsumerGroupHeartbeatRequestData heartbeat(int epoch) {
        return new ConsumerGroupHeartbeatRequestData().setGroupId("group").setMemberId("member").setMemberEpoch(epoch);
    }

    private static ConsumerGroupHeartbeatRequestData subscription(int epoch, String... topics) {
        return heartbeat(epoch).setSubscribedTopicNames(List.of(topics));
    }

    private static ConsumerGroupHeartbeatRequestData owning(ConsumerGroupHeartbeatRequestData request, Uuid topicId) {
        return request.setTopicPartitions(new ArrayList<>(List.of(
                new ConsumerGroupHeartbeatRequestData.TopicPartitions().setTopicId(topicId).setPartitions(List.of(0)))));
    }

    private static ConsumerGroupHeartbeatResponseData answered(int epoch) {
        return new ConsumerGroupHeartbeatResponseData().setMemberId("member").setMemberEpoch(epoch).setHeartbeatIntervalMs(5_000);
    }

    private static ConsumerGroupHeartbeatResponseData assigning(int epoch, Uuid topicId) {
        return answered(epoch).setAssignment(new ConsumerGroupHeartbeatResponseData.Assignment().setTopicPartitions(List.of(
                new ConsumerGroupHeartbeatResponseData.TopicPartitions().setTopicId(topicId).setPartitions(List.of(0)))));
    }

    private static List<Uuid> assignedIds(ConsumerGroupHeartbeatResponseData response) {
        return response.assignment().topicPartitions().stream()
                .map(ConsumerGroupHeartbeatResponseData.TopicPartitions::topicId)
                .toList();
    }

    private static List<Uuid> ownedIds(ConsumerGroupHeartbeatRequestData request) {
        return request.topicPartitions().stream()
                .map(ConsumerGroupHeartbeatRequestData.TopicPartitions::topicId)
                .toList();
    }

    /// The id Metadata gives the client for the virtual topic `name` on `physical`.
    private Uuid idInMetadata(String name, String physical, Uuid physicalId) {
        var metadata = new MetadataResponseData();
        metadata.topics().add(new MetadataResponseData.MetadataResponseTopic().setName(physical).setTopicId(physicalId));
        new MetadataVirtualTopicTransform(virtualTopics).onResponse(new GatewayContext("source", 0L, "alice"), metadata);
        return metadata.topics().stream().filter(topic -> topic.name().equals(name)).findFirst().orElseThrow().topicId();
    }

    @Test
    void assignsTheVirtualTopicIdInALaterHeartbeatWithoutASubscription() {
        // given
        var gateway = new Gateway();
        gateway.send(subscription(0, "orders-eu")).answer(answered(1));

        // when
        var response = gateway.send(heartbeat(1)).answer(assigning(2, ORDERS_ID));

        // then
        assertThat(assignedIds(response))
                .withFailMessage(() -> "The later assignment was not under the id of 'orders-eu': " + response)
                .containsExactly(idInMetadata("orders-eu", "crm.orders", ORDERS_ID));
    }

    @Test
    void reportsOwnedPartitionsToTheBrokerUnderThePhysicalTopicId() {
        // given
        var gateway = new Gateway();
        gateway.send(subscription(0, "orders-eu")).answer(assigning(1, ORDERS_ID));

        // when
        var exchange = gateway.send(owning(heartbeat(1), idInMetadata("orders-eu", "crm.orders", ORDERS_ID)));

        // then
        assertThat(ownedIds(exchange.forwarded()))
                .withFailMessage(() -> "The broker was not told the owned partitions by its own topic id: " + exchange.forwarded())
                .containsExactly(ORDERS_ID);
    }

    @Test
    void asksAnUnknownMemberForItsSubscriptionOnceAndThenAcceptsIt() {
        // given
        var gateway = new Gateway();
        var virtualId = idInMetadata("orders-eu", "crm.orders", ORDERS_ID);

        // when
        var first = gateway.send(owning(heartbeat(5), virtualId));
        var resent = gateway.send(owning(subscription(5, "orders-eu"), virtualId));
        resent.answer(answered(5));
        var next = gateway.send(heartbeat(5));

        // then
        assertThat(first.refusal())
                .withFailMessage(() -> "The unknown member was not asked for its subscription")
                .isEqualTo(Errors.COORDINATOR_NOT_AVAILABLE);
        assertThat(resent.refusal()).withFailMessage(() -> "The resent subscription was refused").isEqualTo(Errors.NONE);
        assertThat(resent.forwarded().subscribedTopicNames()).containsExactly("crm.orders");
        assertThat(ownedIds(resent.forwarded()))
                .withFailMessage(() -> "Partitions owned from before were not reported by the broker's topic id")
                .containsExactly(ORDERS_ID);
        assertThat(next.refusal()).withFailMessage(() -> "The member was asked a second time").isEqualTo(Errors.NONE);
    }

    @Test
    void asksAnUnknownMemberOfPlainTopicsForItsSubscriptionOnceAndThenAcceptsIt() {
        // given
        var gateway = new Gateway();

        // when
        var first = gateway.send(heartbeat(5));
        var resent = gateway.send(subscription(5, "payments"));
        resent.answer(answered(5));
        var next = gateway.send(heartbeat(5));

        // then
        assertThat(first.refusal()).isEqualTo(Errors.COORDINATOR_NOT_AVAILABLE);
        assertThat(resent.refusal()).isEqualTo(Errors.NONE);
        assertThat(resent.forwarded().subscribedTopicNames()).containsExactly("payments");
        assertThat(next.refusal()).withFailMessage(() -> "The member was asked a second time").isEqualTo(Errors.NONE);
    }

    @Test
    void acceptsAnUnknownMemberWhenNoVirtualTopicsAreConfigured() {
        // given
        virtualTopics.reload(Map.of());

        // when
        var exchange = new Gateway().send(heartbeat(5));

        // then
        assertThat(exchange.refusal()).isEqualTo(Errors.NONE);
    }

    @Test
    void acceptsAJoinOfAnUnknownMember() {
        assertThat(new Gateway().send(subscription(0, "orders-eu")).refusal()).isEqualTo(Errors.NONE);
    }

    @Test
    void acceptsALeaveOfAnUnknownMember() {
        assertThat(new Gateway().send(heartbeat(-1)).refusal()).isEqualTo(Errors.NONE);
    }

    @Test
    void asksAMemberAnsweredElsewhereForItsSubscriptionAgain() {
        // given: the member joins here and is then answered with a newer epoch by another replica
        var here = new Gateway();
        var elsewhere = new Gateway();
        here.send(subscription(0, "orders-eu")).answer(answered(1));
        elsewhere.send(subscription(1, "payments")).answer(answered(2));

        // when
        var exchange = here.send(heartbeat(2));

        // then
        assertThat(exchange.refusal())
                .withFailMessage(() -> "The outdated subscription was forwarded: " + exchange.forwarded())
                .isEqualTo(Errors.COORDINATOR_NOT_AVAILABLE);
    }

    @Test
    void withholdsAnAssignmentOfAnUnknownTopicUntilTheTopicIsKnown() {
        // given: the gateway does not know the assigned topic yet
        var gateway = new Gateway();
        gateway.knows(Map.of());
        var join = gateway.send(subscription(0, "orders-eu"));

        // when
        var withheld = join.answer(assigning(1, ORDERS_ID));

        // then
        assertThat(withheld.assignment())
                .withFailMessage(() -> "An assignment the client cannot resolve was delivered: " + withheld)
                .isNull();
        assertThat(gateway.refreshes).withFailMessage(() -> "No metadata refresh was requested").hasValue(1);

        // when the topic is known and the member sends its subscription again
        gateway.knows(Map.of("crm.orders", ORDERS_ID));
        assertThat(gateway.send(heartbeat(1)).refusal()).isEqualTo(Errors.COORDINATOR_NOT_AVAILABLE);
        var response = gateway.send(subscription(1, "orders-eu")).answer(assigning(1, ORDERS_ID));

        // then
        assertThat(assignedIds(response)).containsExactly(idInMetadata("orders-eu", "crm.orders", ORDERS_ID));
    }

    @Test
    void subscribesToTheNewPhysicalTopicOnceAVirtualTopicIsRepointed() {
        // given
        var gateway = new Gateway();
        gateway.send(subscription(0, "orders-eu")).answer(answered(1));
        virtualTopics.reload(Map.of("orders-eu", new VirtualTopicConfig("crm.orders.v2")));

        // when
        var exchange = gateway.send(heartbeat(1));

        // then
        assertThat(exchange.forwarded().subscribedTopicNames()).containsExactly("crm.orders.v2");
    }

    @Test
    void subscribesToTheNameItselfOnceItsVirtualTopicIsRemoved() {
        // given
        var gateway = new Gateway();
        gateway.send(subscription(0, "orders-eu")).answer(answered(1));
        virtualTopics.reload(Map.of());

        // when
        var exchange = gateway.send(heartbeat(1));

        // then
        assertThat(exchange.forwarded().subscribedTopicNames()).containsExactly("orders-eu");
    }

    @Test
    void refusesARegexSubscriptionAsAnInvalidRequest() {
        // when
        var join = new Gateway().send(heartbeat(0).setSubscribedTopicRegex("orders-.*"));

        // then
        assertThat(join.refusal())
                .withFailMessage(() -> "The regex subscription was not refused with INVALID_REQUEST: " + join.refusal())
                .isEqualTo(Errors.INVALID_REQUEST);
    }

    @Test
    void refusesARegexSubscriptionWhenNoVirtualTopicsAreConfigured() {
        // given
        virtualTopics.reload(Map.of());

        // when
        var join = new Gateway().send(heartbeat(0).setSubscribedTopicRegex("orders-.*"));

        // then
        assertThat(join.refusal())
                .withFailMessage(() -> "The regex subscription was not refused without virtual topics: " + join.refusal())
                .isEqualTo(Errors.INVALID_REQUEST);
    }

    @Test
    void refusesARegexSentByAMemberAlreadyInTheGroup() {
        // given
        var gateway = new Gateway();
        gateway.send(subscription(0, "payments")).answer(answered(1));

        // when
        var exchange = gateway.send(heartbeat(1).setSubscribedTopicRegex("orders-.*"));

        // then
        assertThat(exchange.refusal())
                .withFailMessage(() -> "The regex of a member already in the group was not refused: " + exchange.refusal())
                .isEqualTo(Errors.INVALID_REQUEST);
    }

    @Test
    void acceptsAnEmptyRegexThatClearsAnEarlierOne() {
        // given
        var gateway = new Gateway();
        gateway.send(subscription(0, "payments")).answer(answered(1));

        // when
        var exchange = gateway.send(heartbeat(1).setSubscribedTopicRegex(""));

        // then
        assertThat(exchange.refusal())
                .withFailMessage(() -> "The empty regex was refused: " + exchange.refusal())
                .isEqualTo(Errors.NONE);
        assertThat(exchange.forwarded().subscribedTopicRegex())
                .withFailMessage(() -> "The broker was not told to clear the regex: " + exchange.forwarded())
                .isEmpty();
    }

    @Test
    void letsAMemberLeaveWhoseRequestCarriesARegex() {
        // given
        var gateway = new Gateway();
        gateway.send(subscription(0, "payments")).answer(answered(1));

        // when
        var leave = gateway.send(heartbeat(-1).setSubscribedTopicRegex("orders-.*"));

        // then
        assertThat(leave.refusal())
                .withFailMessage(() -> "The leaving member was refused: " + leave.refusal())
                .isEqualTo(Errors.NONE);
    }

    @Test
    void refusesTwoVirtualTopicsOfOnePhysicalTopicNamingOnlyTheTopicsSubscribedTo() {
        // given
        virtualTopics.reload(Map.of(
                "orders-eu", new VirtualTopicConfig("crm.orders"),
                "orders-us", new VirtualTopicConfig("crm.orders")));
        var gateway = new Gateway();

        // when
        var exchange = gateway.send(subscription(0, "orders-eu", "orders-us"));

        // then
        assertThat(exchange.refusal())
                .withFailMessage(() -> "The subscription to 'orders-eu' and 'orders-us' was not refused with INVALID_REQUEST")
                .isEqualTo(Errors.INVALID_REQUEST);
        var message = ((ConsumerGroupHeartbeatResponseData) exchange.context().shortCircuitResult().body()).errorMessage();
        assertThat(message)
                .withFailMessage(() -> "The refusal did not name both subscribed topics: " + message)
                .contains("orders-eu", "orders-us");
        assertThat(message)
                .withFailMessage(() -> "The refusal named a topic the client did not send: " + message)
                .doesNotContain("crm.orders");
    }
}
