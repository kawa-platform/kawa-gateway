package io.jonasg.kawa.mcp.flows;

import io.jonasg.kawa.dataflows.FlowEdgeKind;
import io.jonasg.kawa.dataflows.FlowGraphEdge;
import io.jonasg.kawa.dataflows.FlowGraphStore;
import io.jonasg.kawa.dataflows.FlowNode;
import io.jonasg.kawa.dataflows.FlowNodeKind;
import io.jonasg.kawa.http.modules.ModuleService;
import io.jonasg.kawa.mcp.flows.ApplicationFlowsView.ApplicationView;
import io.jonasg.kawa.mcp.flows.ApplicationFlowsView.LineageView;
import io.jonasg.kawa.mcp.flows.ApplicationFlowsView.ReadView;
import io.jonasg.kawa.mcp.flows.ApplicationFlowsView.WriteView;
import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;

import java.util.List;
import java.util.Locale;
import java.util.Map;

/// The `get_application_flows` tool: the topics an application reads and writes, and which topics' records it moves
/// into which. An application name used under several principals is answered once per principal. Kafka Streams internal
/// topics are folded into their application and system topics are left out.
public final class GetApplicationFlowsMcpTool extends FlowsMcpTool {

    private static final String UNKNOWN_APPLICATION = "no application of that name was active in the window";

    private static final String INPUT_SCHEMA = """
            {
              "type": "object",
              "properties": {
                "application": {
                  "type": "string",
                  "description": "The application's client.id, or `unnamed client` for clients that set none"
                },
                "principal": {
                  "type": "string",
                  "description": "Only the application of this principal, when several principals use the name"
                },
                %s
              },
              "required": ["application"]
            }
            """.formatted(WINDOW_PROPERTY);

    public GetApplicationFlowsMcpTool(McpJsonMapper mapper, FlowGraphStore flowGraph, ModuleService modules) {
        super(mapper, flowGraph, modules);
    }

    @Override
    protected String name() {
        return "get_application_flows";
    }

    @Override
    protected String title() {
        return "Application flows";
    }

    @Override
    protected String description() {
        return "Tells which topics an application reads (with consumer group) and writes, when it was first and last seen on "
                + "each, and which topics' records it moves into which (lineage, `transaction` when seen in a transaction, "
                + "`inferred` when it reads one topic and writes the other). An application is its Kafka client.id; clients that "
                + "set none are the `unnamed client`, told apart by principal. A name used under several principals is answered "
                + "once per principal; pass `principal` to pick one. Topics are named as the application uses them, with the "
                + "physical topic when that is a virtual topic. Needs the data flows module. `window` is one of 15m, 1h, 24h, "
                + "7d (default) or 30d.";
    }

    @Override
    protected String inputSchema() {
        return INPUT_SCHEMA;
    }

    @Override
    protected String outputSchema() {
        return ApplicationFlowsView.SCHEMA;
    }

    @Override
    protected ApplicationFlowsView call(CallToolRequest request) {
        requireModuleOn();
        var application = getRequiredArg(request, "application");
        var principal = getOptionalArg(request, "principal");
        var window = window(request);
        var flows = flowGraph().flows(window, null);
        var graph = flows.graph();
        var nodes = byId(graph.nodes());
        var applications = graph.nodes().stream()
                .filter(node -> node.kind() == FlowNodeKind.APPLICATION && label(node).equals(application))
                .filter(node -> principal.map(wanted -> wanted.equals(flows.principal(node.id()))).orElse(true))
                .map(node -> view(node, flows.principal(node.id()), graph.edges(), nodes))
                .toList();
        if (applications.isEmpty()) {
            throw new IllegalArgumentException(UNKNOWN_APPLICATION);
        }
        return new ApplicationFlowsView(window.value(), graph.warnings(), applications);
    }

    private static ApplicationView view(FlowNode application, String principal, List<FlowGraphEdge> edges,
                                        Map<String, FlowNode> nodes) {
        var id = application.id();
        return new ApplicationView(
                label(application),
                principal,
                edges.stream().filter(edge -> edge.kind() == FlowEdgeKind.READS && edge.to().equals(id))
                        .map(edge -> new ReadView(nodes.get(edge.from()).label(), physicalLabel(nodes, nodes.get(edge.from())),
                                edge.group(), time(edge.firstSeen()), time(edge.lastSeen())))
                        .toList(),
                edges.stream().filter(edge -> edge.kind() == FlowEdgeKind.WRITES && edge.from().equals(id))
                        .map(edge -> new WriteView(nodes.get(edge.to()).label(), physicalLabel(nodes, nodes.get(edge.to())),
                                time(edge.firstSeen()), time(edge.lastSeen())))
                        .toList(),
                edges.stream().filter(edge -> edge.kind() == FlowEdgeKind.LINEAGE && id.equals(edge.via()))
                        .map(edge -> new LineageView(label(nodes, edge.from()), label(nodes, edge.to()),
                                edge.basis().name().toLowerCase(Locale.ROOT), time(edge.firstSeen()), time(edge.lastSeen())))
                        .toList());
    }
}
