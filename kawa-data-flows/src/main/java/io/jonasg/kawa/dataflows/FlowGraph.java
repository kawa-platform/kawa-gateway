package io.jonasg.kawa.dataflows;

import java.util.List;

/// Which applications and topics records move between.
///
/// @param warnings what makes the graph incomplete
public record FlowGraph(List<FlowNode> nodes, List<FlowGraphEdge> edges, List<String> warnings) {
}
