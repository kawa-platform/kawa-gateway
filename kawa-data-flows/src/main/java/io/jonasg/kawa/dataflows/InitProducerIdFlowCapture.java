package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.core.GatewayContext;
import org.apache.kafka.common.message.InitProducerIdRequestData;
import org.apache.kafka.common.message.InitProducerIdResponseData;

/// Forgets the open transaction of a `transactional.id` that is initialized again: the broker aborts it then, as after
/// a producer restart.
final class InitProducerIdFlowCapture implements ApiFlowCapture<InitProducerIdRequestData, InitProducerIdResponseData> {

    private final Transactions transactions;

    InitProducerIdFlowCapture(Transactions transactions) {
        this.transactions = transactions;
    }

    @Override
    public short apiKey() {
        return 22;
    }

    @Override
    public Class<InitProducerIdRequestData> requestType() {
        return InitProducerIdRequestData.class;
    }

    @Override
    public Class<InitProducerIdResponseData> responseType() {
        return InitProducerIdResponseData.class;
    }

    @Override
    public void onRequest(GatewayContext context, Connection connection, InitProducerIdRequestData data) {
        // an idempotent producer has no transactional.id and so no transaction
        if (data.transactionalId() != null) {
            context.state(Initializing.class, new Initializing(connection.client().principal(), data.transactionalId()));
        }
    }

    @Override
    public void onResponse(GatewayContext context, InitProducerIdResponseData data) {
        var initializing = context.state(Initializing.class);
        if (initializing != null && data.errorCode() == 0) {
            transactions.drop(initializing.principal(), initializing.transactionalId());
        }
    }

    private record Initializing(String principal, String transactionalId) {
    }
}
