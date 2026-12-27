package io.jonasg.kawa.http.flows;

import io.jonasg.kawa.dataflows.FlowGraphStore;
import io.jonasg.kawa.http.web.Router;

import java.util.function.BooleanSupplier;

/// Registers the `/flows` routes and `/topics/{name}/flows` on a [Router], backed by the [FlowSettingsService] and
/// the [FlowGraphStore].
public final class FlowsRoutes {

    private FlowsRoutes() {
    }

    /// @param moduleEnabled whether the data flows module is on, asked on every read of the flows
    public static void register(Router router, FlowSettingsService flowSettingsService, FlowGraphStore flowGraph,
            BooleanSupplier moduleEnabled) {
        var mapper = new FlowSettingsConfigMapper();
        router.get("/flows/settings", new GetFlowSettingsHandler(flowSettingsService, mapper))
                .put("/flows/settings", new PutFlowSettingsHandler(flowSettingsService, mapper));
        var queries = new FlowQueryMapper();
        var views = new FlowViewMapper();
        router.get("/flows/graph", new GetFlowGraphHandler(moduleEnabled, flowGraph, queries, views))
                .get("/flows/summary", new GetFlowSummaryHandler(moduleEnabled, flowGraph, queries, views))
                .get("/topics/{name}/flows", new GetTopicFlowsHandler(moduleEnabled, flowGraph, queries, views));
    }
}
