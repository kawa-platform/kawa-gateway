package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.core.GatewayContext;
import org.apache.kafka.common.message.EndTxnRequestData;
import org.apache.kafka.common.message.EndTxnResponseData;

/// Closes a transaction once the broker has ended it; a refused request leaves it open for the retry.
final class EndTxnFlowCapture implements ApiFlowCapture<EndTxnRequestData, EndTxnResponseData> {

    private final FlowCapture capture;

    EndTxnFlowCapture(FlowCapture capture) {
        this.capture = capture;
    }

    @Override
    public short apiKey() {
        return 26;
    }

    @Override
    public Class<EndTxnRequestData> requestType() {
        return EndTxnRequestData.class;
    }

    @Override
    public Class<EndTxnResponseData> responseType() {
        return EndTxnResponseData.class;
    }

    @Override
    public void onRequest(GatewayContext context, Connection connection, EndTxnRequestData data) {
        Connection producer = capture.cells().producer(context, connection, data.transactionalId());
        context.state(Ending.class, new Ending(producer, data.transactionalId(), data.committed()));
    }

    @Override
    public void onResponse(GatewayContext context, EndTxnResponseData data) {
        var ending = context.state(Ending.class);
        if (ending != null && data.errorCode() == 0) {
            capture.transactions().end(ending.producer(), ending.transactionalId(), ending.committed());
        }
    }

    private record Ending(Connection producer, String transactionalId, boolean committed) {
    }
}
