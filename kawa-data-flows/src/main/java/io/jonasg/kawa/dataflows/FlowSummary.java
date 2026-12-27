package io.jonasg.kawa.dataflows;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/// What stands out in a [FlowGraph].
///
/// @param topicsWithoutReader  ids of the topics that are written but not read
/// @param topicsWithoutWriter  ids of the topics that are read but not written
public record FlowSummary(
        List<String> topicsWithoutReader,
        List<String> topicsWithoutWriter
) {

    public static FlowSummary of(FlowGraph graph) {
        Map<String, FlowNode> nodes = new HashMap<>();
        graph.nodes().forEach(node -> nodes.put(node.id(), node));
        Set<String> written = new TreeSet<>();
        Set<String> read = new TreeSet<>();
        for (FlowGraphEdge edge : graph.edges()) {
            if (edge.kind() == FlowEdgeKind.WRITES) {
                addWithPhysical(edge.to(), nodes, written);
            } else if (edge.kind() == FlowEdgeKind.READS) {
                addWithPhysical(edge.from(), nodes, read);
            }
        }
        return new FlowSummary(
                only(written, read, nodes),
                only(read, written, nodes));
    }

    /// The topics of `topics` that `others` lacks. Records written through a virtual topic land in its physical one, so
    /// a virtual topic is not missing what its physical topic has.
    private static List<String> only(Set<String> topics, Set<String> others, Map<String, FlowNode> nodes) {
        return topics.stream()
                .filter(topic -> {
                    FlowNode node = nodes.get(topic);
                    return !others.contains(topic) && (node == null || node.physical() == null || !others.contains(node.physical()));
                })
                .toList();
    }

    /// Traffic through a virtual topic is traffic of its physical topic too.
    private static void addWithPhysical(String topic, Map<String, FlowNode> nodes, Set<String> topics) {
        topics.add(topic);
        FlowNode node = nodes.get(topic);
        if (node != null && node.physical() != null) {
            topics.add(node.physical());
        }
    }
}
