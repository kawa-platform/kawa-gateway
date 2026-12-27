package io.jonasg.kawa.http.flows;

import java.time.Instant;
import java.util.List;

record FlowGraphView(String window, Instant generatedAt, List<String> warnings, List<FlowNodeView> nodes, List<FlowGraphEdgeView> edges) {
}
