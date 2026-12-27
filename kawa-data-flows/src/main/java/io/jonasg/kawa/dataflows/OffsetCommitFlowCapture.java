package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.core.GatewayContext;
import org.apache.kafka.common.message.OffsetCommitRequestData;
import org.apache.kafka.common.message.OffsetCommitResponseData;

import java.util.stream.Collectors;

/// Learns a client's group and its topics from the offsets it commits.
final class OffsetCommitFlowCapture implements ApiFlowCapture<OffsetCommitRequestData, OffsetCommitResponseData> {

    private final ClientGroups groups;

    OffsetCommitFlowCapture(ClientGroups groups) {
        this.groups = groups;
    }

    @Override
    public short apiKey() {
        return 8;
    }

    @Override
    public Class<OffsetCommitRequestData> requestType() {
        return OffsetCommitRequestData.class;
    }

    @Override
    public Class<OffsetCommitResponseData> responseType() {
        return OffsetCommitResponseData.class;
    }

    @Override
    public void onRequest(GatewayContext context, Connection connection, OffsetCommitRequestData data) {
        var topics = data.topics().stream().map(OffsetCommitRequestData.OffsetCommitRequestTopic::name).collect(Collectors.toUnmodifiableSet());
        context.state(GroupUpdate.class, new GroupUpdate(connection, data.groupId(), topics, null, null));
    }

    @Override
    public void onResponse(GatewayContext context, OffsetCommitResponseData data) {
        var update = context.state(GroupUpdate.class);
        // a commit refused on every partition says nothing about the client
        if (update != null && data.topics().stream()
                .anyMatch(topic -> topic.partitions().stream().anyMatch(partition -> partition.errorCode() == 0))) {
            groups.attach(update);
        }
    }
}
