package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.core.GatewayContext;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatRequestData;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatResponseData;

import java.util.Set;

/// Learns a client's group and subscription from a heartbeat of the KIP-848 protocol, which names only what changed.
final class ConsumerGroupHeartbeatFlowCapture implements ApiFlowCapture<ConsumerGroupHeartbeatRequestData, ConsumerGroupHeartbeatResponseData> {

    private final ClientGroups groups;

    ConsumerGroupHeartbeatFlowCapture(ClientGroups groups) {
        this.groups = groups;
    }

    @Override
    public short apiKey() {
        return 68;
    }

    @Override
    public Class<ConsumerGroupHeartbeatRequestData> requestType() {
        return ConsumerGroupHeartbeatRequestData.class;
    }

    @Override
    public Class<ConsumerGroupHeartbeatResponseData> responseType() {
        return ConsumerGroupHeartbeatResponseData.class;
    }

    @Override
    public void onRequest(GatewayContext context, Connection connection, ConsumerGroupHeartbeatRequestData data) {
        var names = data.subscribedTopicNames();
        var regex = data.subscribedTopicRegex();
        context.state(GroupUpdate.class, new GroupUpdate(connection, data.groupId(), Set.of(),
                names == null ? null : Set.copyOf(names), regex == null ? null : !regex.isEmpty()));
    }

    @Override
    public void onResponse(GatewayContext context, ConsumerGroupHeartbeatResponseData data) {
        var update = context.state(GroupUpdate.class);
        if (update != null && data.errorCode() == 0) {
            groups.attach(update);
        }
    }
}
