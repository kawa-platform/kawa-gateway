package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.core.GatewayContext;
import org.apache.kafka.common.message.OffsetFetchRequestData;
import org.apache.kafka.common.message.OffsetFetchResponseData;

import java.util.Set;
import java.util.stream.Collectors;

/// Learns a client's group and its topics from the offsets it asks for. Asked for every committed topic, the topics
/// are those of the response, under the broker's names.
final class OffsetFetchFlowCapture implements ApiFlowCapture<OffsetFetchRequestData, OffsetFetchResponseData> {

    /// Marks a request that asked for every committed topic.
    private enum AllTopics {
        INSTANCE
    }

    private final ClientGroups groups;

    OffsetFetchFlowCapture(ClientGroups groups) {
        this.groups = groups;
    }

    @Override
    public short apiKey() {
        return 9;
    }

    @Override
    public Class<OffsetFetchRequestData> requestType() {
        return OffsetFetchRequestData.class;
    }

    @Override
    public Class<OffsetFetchResponseData> responseType() {
        return OffsetFetchResponseData.class;
    }

    @Override
    public void onRequest(GatewayContext context, Connection connection, OffsetFetchRequestData data) {
        var topics = data.topics() == null
                ? null
                : data.topics().stream().map(OffsetFetchRequestData.OffsetFetchRequestTopic::name).collect(Collectors.toUnmodifiableSet());
        context.state(GroupUpdate.class, new GroupUpdate(connection, data.groupId(), topics == null ? Set.of() : topics, null, null));
        if (topics == null) {
            context.state(AllTopics.class, AllTopics.INSTANCE);
        }
    }

    @Override
    public void onResponse(GatewayContext context, OffsetFetchResponseData data) {
        var update = context.state(GroupUpdate.class);
        if (update == null || data.errorCode() != 0 || !succeeded(data)) {
            return;
        }
        if (context.state(AllTopics.class) != null) {
            var topics = data.topics().stream().map(OffsetFetchResponseData.OffsetFetchResponseTopic::name).collect(Collectors.toUnmodifiableSet());
            update = new GroupUpdate(update.client(), update.group(), topics, null, null);
        }
        groups.attach(update);
    }

    /// A group with nothing committed answers without partitions; that is no refusal.
    private static boolean succeeded(OffsetFetchResponseData data) {
        boolean partitions = false;
        for (var topic : data.topics()) {
            for (var partition : topic.partitions()) {
                if (partition.errorCode() == 0) {
                    return true;
                }
                partitions = true;
            }
        }
        return !partitions;
    }
}
