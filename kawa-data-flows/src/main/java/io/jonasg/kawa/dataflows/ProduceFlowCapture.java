package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.core.GatewayContext;
import io.jonasg.kawa.virtualtopic.VirtualTopicManager;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.record.internal.BaseRecords;

/// Captures writes from the Produce request, so that a request without a response (`acks=0`) is seen too.
final class ProduceFlowCapture implements ApiFlowCapture<ProduceRequestData, ProduceResponseData> {

    private final FlowCapture capture;
    private final VirtualTopicManager virtualTopics;

    ProduceFlowCapture(FlowCapture capture, VirtualTopicManager virtualTopics) {
        this.capture = capture;
        this.virtualTopics = virtualTopics;
    }

    @Override
    public short apiKey() {
        return 0;
    }

    @Override
    public Class<ProduceRequestData> requestType() {
        return ProduceRequestData.class;
    }

    @Override
    public Class<ProduceResponseData> responseType() {
        return ProduceResponseData.class;
    }

    @Override
    public void onRequest(GatewayContext context, Connection connection, ProduceRequestData data) {
        if (data.transactionalId() != null) {
            onTransactionalRequest(context, connection, data);
            return;
        }
        for (ProduceRequestData.TopicProduceData topic : data.topicData()) {
            capture(connection, topic);
        }
    }

    /// Kept apart, so that the method every other producer goes through stays small enough to inline.
    private void onTransactionalRequest(GatewayContext context, Connection connection, ProduceRequestData data) {
        String transactionalId = data.transactionalId();
        Connection producer = capture.cells().producer(context, connection, transactionalId);
        for (ProduceRequestData.TopicProduceData topic : data.topicData()) {
            if (capture(producer, topic)) {
                capture.transactions().wrote(producer.client().principal(), transactionalId, topic.name());
            }
        }
    }

    /// Whether the topic was written to.
    private boolean capture(Connection connection, ProduceRequestData.TopicProduceData topic) {
        var partitions = topic.partitionData();
        for (int i = 0; i < partitions.size(); i++) {
            // a partition without data records is not a write
            if (partitions.get(i).records() instanceof BaseRecords batches && RecordBatches.hasRecords(batches)) {
                capture.touch(connection, FlowEdgeKind.WRITES, topic.name(), virtualTopics.toPhysical(topic.name()));
                return true;
            }
        }
        return false;
    }
}
