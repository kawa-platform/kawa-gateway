package io.jonasg.kawa.http.flows;

import io.jonasg.kawa.dataflows.FlowGraphStore;
import io.jonasg.kawa.http.web.Router;

import java.util.function.BooleanSupplier;

/// Serves `GET /flows/graph`.
final class GetFlowGraphHandler extends FlowReadHandler {

    private final FlowGraphStore flowGraph;
    private final FlowQueryMapper queries;
    private final FlowViewMapper views;

    GetFlowGraphHandler(BooleanSupplier moduleEnabled, FlowGraphStore flowGraph, FlowQueryMapper queries, FlowViewMapper views) {
        super(moduleEnabled);
        this.flowGraph = flowGraph;
        this.queries = queries;
        this.views = views;
    }

    @Override
    Router.Response<?> read(Router.Request request) {
        var query = request.queryParams();
        var window = queries.toWindow(query);
        var flows = flowGraph.flows(window, queries.toCluster(query));
        return Router.Response.ok(views.toFlowGraphView(window, flowGraph.now(), flows));
    }
}
