package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.core.GatewayContext;
import org.apache.kafka.common.message.HeartbeatRequestData;
import org.apache.kafka.common.message.HeartbeatResponseData;

/// Learns a client's group from a classic Heartbeat, the only group request a member that does not rejoin is sure to
/// keep sending, for instance when it commits through a transactional producer after the gateway restarted.
final class HeartbeatFlowCapture implements ApiFlowCapture<HeartbeatRequestData, HeartbeatResponseData> {

    private final ClientGroups groups;

    HeartbeatFlowCapture(ClientGroups groups) {
        this.groups = groups;
    }

    @Override
    public short apiKey() {
        return 12;
    }

    @Override
    public Class<HeartbeatRequestData> requestType() {
        return HeartbeatRequestData.class;
    }

    @Override
    public Class<HeartbeatResponseData> responseType() {
        return HeartbeatResponseData.class;
    }

    @Override
    public void onRequest(GatewayContext context, Connection connection, HeartbeatRequestData data) {
        context.state(GroupUpdate.class, GroupUpdate.membership(connection, data.groupId()));
    }

    @Override
    public void onResponse(GatewayContext context, HeartbeatResponseData data) {
        var update = context.state(GroupUpdate.class);
        if (update != null && data.errorCode() == 0) {
            groups.attach(update);
        }
    }
}
