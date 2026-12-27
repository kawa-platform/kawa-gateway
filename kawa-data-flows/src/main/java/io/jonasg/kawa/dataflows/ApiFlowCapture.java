package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.core.GatewayContext;

/// Captures the traffic of one API, identified by its api key.
///
/// @param <Req>  the decoded request body type
/// @param <Resp> the decoded response body type
interface ApiFlowCapture<Req, Resp> {

    short apiKey();

    Class<Req> requestType();

    Class<Resp> responseType();

    void onRequest(GatewayContext context, Connection connection, Req body);

    default void onResponse(GatewayContext context, Resp body) {
        // nothing to capture
    }
}
