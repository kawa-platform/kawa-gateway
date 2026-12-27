package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.core.GatewayContext;
import org.apache.kafka.common.message.AddPartitionsToTxnRequestData;
import org.apache.kafka.common.message.AddPartitionsToTxnResponseData;

/// Learns the topics written in a transaction from clients that announce them; newer ones only say it on Produce.
final class AddPartitionsToTxnFlowCapture implements ApiFlowCapture<AddPartitionsToTxnRequestData, AddPartitionsToTxnResponseData> {

    private final Transactions transactions;

    AddPartitionsToTxnFlowCapture(Transactions transactions) {
        this.transactions = transactions;
    }

    @Override
    public short apiKey() {
        return 24;
    }

    @Override
    public Class<AddPartitionsToTxnRequestData> requestType() {
        return AddPartitionsToTxnRequestData.class;
    }

    @Override
    public Class<AddPartitionsToTxnResponseData> responseType() {
        return AddPartitionsToTxnResponseData.class;
    }

    @Override
    public void onRequest(GatewayContext context, Connection connection, AddPartitionsToTxnRequestData data) {
        for (var topic : data.v3AndBelowTopics()) {
            transactions.wrote(connection.client().principal(), data.v3AndBelowTransactionalId(), topic.name());
        }
    }
}
