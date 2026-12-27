package io.jonasg.kawa.http.flows;

import io.jonasg.kawa.dataflows.FlowGraphStore;
import io.jonasg.kawa.dataflows.TopicFlows;
import io.jonasg.kawa.http.web.Router;

import java.util.function.BooleanSupplier;

/// Serves `GET /topics/{name}/flows`: who writes and reads a topic, and what is downstream of it.
final class GetTopicFlowsHandler extends FlowReadHandler {

    private final FlowGraphStore flowGraph;
    private final FlowQueryMapper queries;
    private final FlowViewMapper views;

    GetTopicFlowsHandler(BooleanSupplier moduleEnabled, FlowGraphStore flowGraph, FlowQueryMapper queries, FlowViewMapper views) {
        super(moduleEnabled);
        this.flowGraph = flowGraph;
        this.queries = queries;
        this.views = views;
    }

    @Override
    Router.Response<?> read(Router.Request request) {
        var topic = request.pathParams().get("name");
        var window = queries.toWindow(request.queryParams());
        int hops = queries.toHops(request.queryParams());
        var flows = flowGraph.flowsAround(window, topic);
        return Router.Response.ok(views.toTopicFlowsView(topic, window, flowGraph.now(), flows,
                TopicFlows.of(flows.graph(), topic, hops)));
    }
}
