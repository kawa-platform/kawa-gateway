package io.jonasg.kawa.virtualtopic.transform;

import io.jonasg.kawa.config.VirtualTopicConfig;
import io.jonasg.kawa.core.GatewayContext;
import io.jonasg.kawa.virtualtopic.VirtualTopicManager;
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor;
import org.apache.kafka.clients.consumer.internals.ConsumerProtocol;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.JoinGroupResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.Utils;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/// JoinGroup of a classic consumer as the member sees it.
class JoinGroupVirtualTopicTransformTest {

    private final JoinGroupVirtualTopicTransform transform = new JoinGroupVirtualTopicTransform(new VirtualTopicManager(Map.of(
            "orders-eu", new VirtualTopicConfig("orders-v2"),
            "orders-us", new VirtualTopicConfig("orders-v2"))));

    @Test
    void refusesJoinGroupSubscribingToTwoVirtualTopicsOnOnePhysicalTopic() {
        // given a consumer in group g1 subscribing to both virtual topics on orders-v2
        var context = new GatewayContext("source", 0L, "alice");
        var subscription = ConsumerProtocol.serializeSubscription(
                new ConsumerPartitionAssignor.Subscription(List.of("orders-eu", "orders-us")));
        var requestData = new JoinGroupRequestData().setGroupId("g1").setProtocolType("consumer");
        requestData.protocols().add(new JoinGroupRequestData.JoinGroupRequestProtocol()
                .setName("range")
                .setMetadata(Utils.toArray(subscription)));

        // when
        transform.onRequest(context, requestData);

        // then
        var shortCircuit = context.shortCircuitResult();
        assertThat(shortCircuit)
                .withFailMessage(() -> "JoinGroup subscribing to 'orders-eu' and 'orders-us' on one physical topic was forwarded to the broker")
                .isNotNull();

        Object body = shortCircuit.body();
        assertThat(body).isInstanceOf(JoinGroupResponseData.class);
        assertThat(((JoinGroupResponseData) body).errorCode())
                .withFailMessage(() -> "JoinGroup subscribing to 'orders-eu' and 'orders-us' was not refused with INVALID_REQUEST")
                .isEqualTo(Errors.INVALID_REQUEST.code());
    }
}
