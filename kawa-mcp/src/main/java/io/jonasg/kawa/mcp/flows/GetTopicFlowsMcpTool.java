package io.jonasg.kawa.mcp.flows;

import io.jonasg.kawa.dataflows.FlowEdgeKind;
import io.jonasg.kawa.dataflows.FlowGraphEdge;
import io.jonasg.kawa.dataflows.FlowGraphStore;
import io.jonasg.kawa.dataflows.FlowNode;
import io.jonasg.kawa.dataflows.FlowNodeKind;
import io.jonasg.kawa.dataflows.Flows;
import io.jonasg.kawa.dataflows.TopicFlows;
import io.jonasg.kawa.http.modules.ModuleService;
import io.jonasg.kawa.mcp.flows.TopicFlowsView.ClientView;
import io.jonasg.kawa.mcp.flows.TopicFlowsView.LineageView;
import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;

/// The `get_topic_flows` tool: which applications write and read a topic, which topics feed it and which it feeds, and
/// what lies downstream of it. A topic asked for by name is answered even when it is a Kafka Streams internal topic or
/// a system topic; every other answer leaves those out. A virtual topic is listed under the name its client used, with
/// the physical topic behind it.
public final class GetTopicFlowsMcpTool extends FlowsMcpTool {

    private static final String INPUT_SCHEMA = """
            {
              "type": "object",
              "properties": {
                "topicName": {
                  "type": "string",
                  "description": "Name of the topic to look up"
                },
                %s
              },
              "required": ["topicName"]
            }
            """.formatted(WINDOW_PROPERTY);

    public GetTopicFlowsMcpTool(McpJsonMapper mapper, FlowGraphStore flowGraph, ModuleService modules) {
        super(mapper, flowGraph, modules);
    }

    @Override
    protected String name() {
        return "get_topic_flows";
    }

    @Override
    protected String title() {
        return "Topic flows";
    }

    @Override
    protected String description() {
        return "Tells which applications write to and read from a topic (with principal, consumer group and when they were "
                + "first and last seen), which topics feed it and which it feeds (lineage, `transaction` when seen in a "
                + "transaction, `inferred` when one application reads one topic and writes the other), and the chains of "
                + "applications and topics downstream of it, to judge who a change to the topic affects. Clients are listed "
                + "under the topic name they use, with the physical topic when that is a virtual topic. An application that "
                + "set no client.id is the `unnamed client`. Needs the data flows module. `window` is one of 15m, 1h, 24h, 7d "
                + "(default) or 30d.";
    }

    @Override
    protected String inputSchema() {
        return INPUT_SCHEMA;
    }

    @Override
    protected String outputSchema() {
        return TopicFlowsView.SCHEMA;
    }

    @Override
    protected TopicFlowsView call(CallToolRequest request) {
        requireModuleOn();
        var topic = getRequiredArg(request, "topicName");
        var window = window(request);
        var flows = flowGraph().flowsAround(window, topic);
        var graph = flows.graph();
        var nodes = byId(graph.nodes());
        if (graph.nodes().stream().noneMatch(node -> node.kind() == FlowNodeKind.TOPIC && node.label().equals(topic))) {
            throw new IllegalArgumentException(NO_FLOWS);
        }
        var topicFlows = TopicFlows.of(graph, topic, 1);
        var warnings = new ArrayList<>(graph.warnings());
        if (topicFlows.downstreamTruncated()) {
            warnings.add("only the first " + TopicFlows.MAX_CHAINS + " downstream chains are listed");
        }
        return new TopicFlowsView(
                topic,
                window.value(),
                List.copyOf(warnings),
                topicFlows.writers().stream().map(edge -> client(flows, nodes, edge, edge.from(), edge.to())).toList(),
                topicFlows.readers().stream().map(edge -> client(flows, nodes, edge, edge.to(), edge.from())).toList(),
                lineage(graph.edges(), nodes, topic, FlowGraphEdge::to, FlowGraphEdge::from),
                lineage(graph.edges(), nodes, topic, FlowGraphEdge::from, FlowGraphEdge::to),
                topicFlows.downstream().stream()
                        .map(chain -> chain.stream().map(id -> label(nodes, id)).toList())
                        .toList());
    }

    private static ClientView client(Flows flows, Map<String, FlowNode> nodes, FlowGraphEdge edge, String application,
                                     String topic) {
        var topicNode = nodes.get(topic);
        return new ClientView(
                label(nodes, application),
                flows.principal(application),
                topicNode.label(),
                physicalLabel(nodes, topicNode),
                edge.kind() == FlowEdgeKind.READS ? edge.group() : null,
                time(edge.firstSeen()),
                time(edge.lastSeen()));
    }

    /// The lineage edges whose `asked` end is the topic, with the topic at their `other` end.
    private static List<LineageView> lineage(List<FlowGraphEdge> edges, Map<String, FlowNode> nodes, String topic,
                                             Function<FlowGraphEdge, String> asked, Function<FlowGraphEdge, String> other) {
        return edges.stream()
                .filter(edge -> edge.kind() == FlowEdgeKind.LINEAGE && label(nodes, asked.apply(edge)).equals(topic))
                .map(edge -> new LineageView(label(nodes, other.apply(edge)), label(nodes, edge.via()),
                        edge.basis().name().toLowerCase(Locale.ROOT)))
                .toList();
    }
}
