package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.core.GatewayContext;
import io.jonasg.kawa.virtualtopic.FetchSessionRegistry;
import io.jonasg.kawa.virtualtopic.VirtualTopicManager;
import io.jonasg.kawa.virtualtopic.VirtualTopicState;
import org.apache.kafka.common.message.FetchRequestData;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.record.internal.BaseRecords;
import org.jspecify.annotations.Nullable;

/// Captures reads from the Fetch response. The response names physical topics, so the request remembers the virtual
/// names the client used; an incremental fetch leaves topics out, and their names come from the fetch session.
final class FetchFlowCapture implements ApiFlowCapture<FetchRequestData, FetchResponseData> {

    private final FlowCapture capture;
    private final VirtualTopicManager virtualTopics;
    private final FetchSessionRegistry fetchSessions;

    FetchFlowCapture(FlowCapture capture, VirtualTopicManager virtualTopics, FetchSessionRegistry fetchSessions) {
        this.capture = capture;
        this.virtualTopics = virtualTopics;
        this.fetchSessions = fetchSessions;
    }

    @Override
    public short apiKey() {
        return 1;
    }

    @Override
    public Class<FetchRequestData> requestType() {
        return FetchRequestData.class;
    }

    @Override
    public Class<FetchResponseData> responseType() {
        return FetchResponseData.class;
    }

    @Override
    public void onRequest(GatewayContext context, Connection connection, FetchRequestData data) {
        context.connectionIdentity(connection);
        var topics = data.topics();
        for (int i = 0; i < topics.size(); i++) {
            String name = topics.get(i).topic();
            String physical = virtualTopics.toPhysical(name);
            if (!physical.equals(name)) {
                // the state VirtualTopicInterceptor records the same rename in next, so nothing is allocated twice
                VirtualTopicState.from(context).record(physical, name);
            }
        }
    }

    @Override
    public void onResponse(GatewayContext context, FetchResponseData data) {
        var topics = data.responses();
        if (topics.isEmpty()) {
            return;
        }
        if (!(context.connectionIdentity() instanceof Connection connection)) {
            return;
        }
        for (int i = 0; i < topics.size(); i++) {
            var topic = topics.get(i);
            var partitions = topic.partitions();
            for (int j = 0; j < partitions.size(); j++) {
                var partition = partitions.get(j);
                // a partition without data records, such as one with only a transaction marker, is not a read
                if (partition.errorCode() == 0 && partition.records() instanceof BaseRecords batches
                        && RecordBatches.hasRecords(batches)) {
                    String physical = topic.topic();
                    capture.touch(connection, FlowEdgeKind.READS, clientName(context, data.sessionId(), physical), physical);
                    break;
                }
            }
        }
    }

    private String clientName(GatewayContext context, int sessionId, String physical) {
        VirtualTopicState state = context.state(VirtualTopicState.class);
        @Nullable String virtual = state == null ? null : state.virtualFor(physical);
        if (virtual == null && sessionId != 0 && virtualTopics.hasVirtualTopic(physical)) {
            virtual = fetchSessions.virtualFor(context.source(), sessionId, physical);
        }
        return virtual == null ? physical : virtual;
    }
}
