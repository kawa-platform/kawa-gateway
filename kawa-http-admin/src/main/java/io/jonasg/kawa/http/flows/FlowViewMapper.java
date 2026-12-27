package io.jonasg.kawa.http.flows;

import io.jonasg.kawa.dataflows.FlowGraph;
import io.jonasg.kawa.dataflows.FlowGraphEdge;
import io.jonasg.kawa.dataflows.FlowIdentity;
import io.jonasg.kawa.dataflows.FlowNode;
import io.jonasg.kawa.dataflows.FlowNodeKind;
import io.jonasg.kawa.dataflows.FlowSummary;
import io.jonasg.kawa.dataflows.Flows;
import io.jonasg.kawa.dataflows.TopicFlows;
import io.jonasg.kawa.dataflows.Window;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Stream;

/// Converts flows into the response bodies of the flow reads.
final class FlowViewMapper {

    FlowGraphView toFlowGraphView(Window window, Instant generatedAt, Flows flows) {
        FlowGraph graph = flows.graph();
        var identities = flows.identities(graph.edges());
        return new FlowGraphView(window.value(), generatedAt, graph.warnings(),
                graph.nodes().stream().map(node -> toFlowNodeView(node, identities)).toList(),
                toFlowGraphEdgeViews(graph.edges()));
    }

    TopicFlowsView toTopicFlowsView(String topic, Window window, Instant generatedAt, Flows flows, TopicFlows topicFlows) {
        var nodes = nodes(flows.graph());
        var identities = flows.identities(Stream.concat(topicFlows.writers().stream(), topicFlows.readers().stream()).toList());
        var writers = topicFlows.writers().stream()
                .map(edge -> new TopicFlowsView.NodeEdge(toFlowNodeView(nodes.get(edge.from()), identities), toFlowGraphEdgeView(edge)))
                .toList();
        var readers = topicFlows.readers().stream()
                .map(edge -> new TopicFlowsView.NodeEdge(toFlowNodeView(nodes.get(edge.to()), identities), toFlowGraphEdgeView(edge)))
                .toList();
        var impact = new TopicFlowsView.Impact(topicFlows.readingApplications(), topicFlows.writingApplications(),
                topicFlows.downstream());
        var warnings = new ArrayList<>(flows.graph().warnings());
        if (topicFlows.downstreamTruncated()) {
            warnings.add("only the first " + TopicFlows.MAX_CHAINS + " downstream chains are listed");
        }
        return new TopicFlowsView(topic, window.value(), generatedAt, warnings, writers, readers, impact);
    }

    FlowSummaryView toFlowSummaryView(Window window, Instant generatedAt, Flows flows, FlowSummary summary) {
        return new FlowSummaryView(window.value(), generatedAt, flows.graph().warnings(), summary.topicsWithoutReader(),
                summary.topicsWithoutWriter());
    }

    private static Map<String, FlowNode> nodes(FlowGraph graph) {
        Map<String, FlowNode> nodes = new HashMap<>();
        graph.nodes().forEach(node -> nodes.put(node.id(), node));
        return nodes;
    }

    private static FlowNodeView toFlowNodeView(FlowNode node, Map<String, List<FlowIdentity>> identities) {
        boolean topic = node.kind() == FlowNodeKind.TOPIC;
        return new FlowNodeView(node.id(), node.kind().name().toLowerCase(Locale.ROOT), node.label(), node.virtualCluster(),
                topic ? node.virtual() : null,
                node.physical(),
                topic ? null : node.unidentified(),
                topic ? null : identities.getOrDefault(node.id(), List.of()));
    }

    private static List<FlowGraphEdgeView> toFlowGraphEdgeViews(List<FlowGraphEdge> edges) {
        var views = new ArrayList<FlowGraphEdgeView>(edges.size());
        edges.forEach(edge -> views.add(toFlowGraphEdgeView(edge)));
        return views;
    }

    private static FlowGraphEdgeView toFlowGraphEdgeView(FlowGraphEdge edge) {
        return new FlowGraphEdgeView(edge.from(), edge.to(), edge.kind().name().toLowerCase(Locale.ROOT),
                edge.firstSeen(), edge.lastSeen(), edge.group(),
                edge.basis() == null ? null : edge.basis().name().toLowerCase(Locale.ROOT), edge.via());
    }
}
