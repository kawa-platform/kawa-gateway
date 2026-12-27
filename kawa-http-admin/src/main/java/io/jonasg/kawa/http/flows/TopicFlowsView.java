package io.jonasg.kawa.http.flows;

import java.time.Instant;
import java.util.List;

record TopicFlowsView(
        String topic,
        String window,
        Instant generatedAt,
        List<String> warnings,
        List<NodeEdge> writers,
        List<NodeEdge> readers,
        Impact impact
) {

    record NodeEdge(FlowNodeView node, FlowGraphEdgeView edge) {
    }

    record Impact(int readers, int writers, List<List<String>> downstream) {
    }
}
