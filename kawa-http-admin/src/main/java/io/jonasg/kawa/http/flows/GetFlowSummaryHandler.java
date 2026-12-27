package io.jonasg.kawa.http.flows;

import io.jonasg.kawa.dataflows.FlowGraphStore;
import io.jonasg.kawa.dataflows.FlowSummary;
import io.jonasg.kawa.http.web.Router;

import java.util.function.BooleanSupplier;

/// Serves `GET /flows/summary`.
final class GetFlowSummaryHandler extends FlowReadHandler {

    private final FlowGraphStore flowGraph;
    private final FlowQueryMapper queries;
    private final FlowViewMapper views;

    GetFlowSummaryHandler(BooleanSupplier moduleEnabled, FlowGraphStore flowGraph, FlowQueryMapper queries, FlowViewMapper views) {
        super(moduleEnabled);
        this.flowGraph = flowGraph;
        this.queries = queries;
        this.views = views;
    }

    @Override
    Router.Response<?> read(Router.Request request) {
        var window = queries.toWindow(request.queryParams());
        var flows = flowGraph.flows(window, queries.toCluster(request.queryParams()));
        return Router.Response.ok(views.toFlowSummaryView(window, flowGraph.now(), flows, FlowSummary.of(flows.graph())));
    }
}
