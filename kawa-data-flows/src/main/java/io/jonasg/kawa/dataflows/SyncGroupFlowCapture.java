package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.core.GatewayContext;
import org.apache.kafka.common.message.SyncGroupRequestData;
import org.apache.kafka.common.message.SyncGroupResponseData;

/// Learns a client's group from a classic SyncGroup.
final class SyncGroupFlowCapture implements ApiFlowCapture<SyncGroupRequestData, SyncGroupResponseData> {

    private final ClientGroups groups;

    SyncGroupFlowCapture(ClientGroups groups) {
        this.groups = groups;
    }

    @Override
    public short apiKey() {
        return 14;
    }

    @Override
    public Class<SyncGroupRequestData> requestType() {
        return SyncGroupRequestData.class;
    }

    @Override
    public Class<SyncGroupResponseData> responseType() {
        return SyncGroupResponseData.class;
    }

    @Override
    public void onRequest(GatewayContext context, Connection connection, SyncGroupRequestData data) {
        context.state(GroupUpdate.class, GroupUpdate.membership(connection, data.groupId()));
    }

    @Override
    public void onResponse(GatewayContext context, SyncGroupResponseData data) {
        var update = context.state(GroupUpdate.class);
        if (update != null && data.errorCode() == 0) {
            groups.attach(update);
        }
    }
}
