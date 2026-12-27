package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.core.GatewayContext;
import io.jonasg.kawa.core.Interceptor;
import io.jonasg.kawa.core.Request;
import io.jonasg.kawa.core.Response;
import io.jonasg.kawa.virtualtopic.FetchSessionRegistry;
import io.jonasg.kawa.virtualtopic.VirtualTopicManager;

import java.util.List;

/// Captures what clients write and read. It only observes: a failure to capture is counted and the request or
/// response goes on unchanged.
///
/// It runs after authorization and governance, which keep refused topics from being captured, and before virtual
/// topics, so it sees requests under the client's names and responses under the broker's.
public final class FlowInterceptor implements Interceptor {

    private final FlowCapture capture;
    private final FlowCaptureRegistry registry;

    public FlowInterceptor(FlowCapture capture, VirtualTopicManager virtualTopics, FetchSessionRegistry fetchSessions) {
        this.capture = capture;
        this.registry = new FlowCaptureRegistry(List.of(
                new ProduceFlowCapture(capture, virtualTopics),
                new FetchFlowCapture(capture, virtualTopics, fetchSessions),
                new OffsetCommitFlowCapture(capture.groups()),
                new OffsetFetchFlowCapture(capture.groups()),
                new JoinGroupFlowCapture(capture.groups()),
                new SyncGroupFlowCapture(capture.groups()),
                new HeartbeatFlowCapture(capture.groups()),
                new ConsumerGroupHeartbeatFlowCapture(capture.groups()),
                new InitProducerIdFlowCapture(capture.transactions()),
                new AddPartitionsToTxnFlowCapture(capture.transactions()),
                new TxnOffsetCommitFlowCapture(capture, virtualTopics),
                new EndTxnFlowCapture(capture)));
    }

    @Override
    public boolean appliesToRequest(Request request) {
        return registry.get(request.apiKey()) != null;
    }

    @Override
    public boolean appliesToResponse(Response response) {
        return registry.get(response.apiKey()) != null;
    }

    @Override
    public void onRequest(GatewayContext context, Request request) {
        try {
            var api = registry.get(request.apiKey());
            if (api != null) {
                onRequest(api, context, request);
            }
        } catch (RuntimeException e) {
            capture.failed(e);
        }
    }

    @Override
    public void onResponse(GatewayContext context, Response response) {
        try {
            var api = registry.get(response.apiKey());
            if (api != null) {
                onResponse(api, context, response.body());
            }
        } catch (RuntimeException e) {
            capture.failed(e);
        }
    }

    private <T> void onRequest(ApiFlowCapture<T, ?> api, GatewayContext context, Request request) {
        T body = api.requestType().cast(request.body());
        if (body != null) {
            api.onRequest(context, capture.cells().connection(context, request.clientId()), body);
        }
    }

    private <T> void onResponse(ApiFlowCapture<?, T> api, GatewayContext context, Object responseBody) {
        T body = api.responseType().cast(responseBody);
        if (body != null) {
            api.onResponse(context, body);
        }
    }
}
