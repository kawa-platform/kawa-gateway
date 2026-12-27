package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.core.GatewayContext;
import org.apache.kafka.clients.consumer.internals.ConsumerProtocol;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.JoinGroupResponseData;
import org.jspecify.annotations.Nullable;

import java.nio.ByteBuffer;
import java.util.HashSet;
import java.util.Set;

/// Learns a client's group from a classic JoinGroup, and the topics it subscribes to from the metadata a consumer
/// sends for each assignment strategy it offers.
final class JoinGroupFlowCapture implements ApiFlowCapture<JoinGroupRequestData, JoinGroupResponseData> {

    private final ClientGroups groups;

    JoinGroupFlowCapture(ClientGroups groups) {
        this.groups = groups;
    }

    @Override
    public short apiKey() {
        return 11;
    }

    @Override
    public Class<JoinGroupRequestData> requestType() {
        return JoinGroupRequestData.class;
    }

    @Override
    public Class<JoinGroupResponseData> responseType() {
        return JoinGroupResponseData.class;
    }

    @Override
    public void onRequest(GatewayContext context, Connection connection, JoinGroupRequestData data) {
        context.state(GroupUpdate.class, new GroupUpdate(connection, data.groupId(), Set.of(), subscribedTopics(data), null));
    }

    @Override
    public void onResponse(GatewayContext context, JoinGroupResponseData data) {
        var update = context.state(GroupUpdate.class);
        if (update != null && data.errorCode() == 0) {
            groups.attach(update);
        }
    }

    /// The topics the member subscribes to, or `null` when the request does not tell: it is not of a consumer, or its
    /// metadata cannot be read.
    private static @Nullable Set<String> subscribedTopics(JoinGroupRequestData data) {
        if (!ConsumerProtocol.PROTOCOL_TYPE.equals(data.protocolType())) {
            return null;
        }
        try {
            Set<String> topics = new HashSet<>();
            for (var protocol : data.protocols()) {
                topics.addAll(ConsumerProtocol.deserializeSubscription(ByteBuffer.wrap(protocol.metadata())).topics());
            }
            return topics;
        } catch (RuntimeException e) {
            // the group is still worth knowing, and the broker is the one to refuse the request
            return null;
        }
    }
}
