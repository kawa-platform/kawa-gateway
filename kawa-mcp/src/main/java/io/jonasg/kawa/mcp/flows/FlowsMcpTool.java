package io.jonasg.kawa.mcp.flows;

import io.jonasg.kawa.config.ModuleId;
import io.jonasg.kawa.dataflows.FlowGraphStore;
import io.jonasg.kawa.dataflows.FlowNode;
import io.jonasg.kawa.dataflows.FlowNodeKind;
import io.jonasg.kawa.dataflows.Window;
import io.jonasg.kawa.http.modules.ModuleService;
import io.jonasg.kawa.mcp.McpTool;
import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.ToolAnnotations;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/// What the data flows tools share: they read the [FlowGraphStore] while the data flows module is on, take the same
/// optional `window` argument and name an application the way the flow graph labels it.
abstract class FlowsMcpTool extends McpTool {

    /// How an application that set no `client.id` is called.
    static final String UNNAMED_CLIENT = "unnamed client";

    static final String NO_FLOWS = "no flows in the window";

    /// The `window` property of both input schemas.
    static final String WINDOW_PROPERTY = """
            "window": {
              "type": "string",
              "default": "7d",
              "description": "How far back to look: 15m, 1h, 24h, 7d or 30d"
            }""";

    private static final Window DEFAULT_WINDOW = Window.D7;

    private final FlowGraphStore flowGraph;
    private final ModuleService modules;

    FlowsMcpTool(McpJsonMapper mapper, FlowGraphStore flowGraph, ModuleService modules) {
        super(mapper);
        this.flowGraph = flowGraph;
        this.modules = modules;
    }

    @Override
    protected final ToolAnnotations annotations() {
        return ToolAnnotations.builder()
                .title(title())
                .readOnlyHint(true)
                .destructiveHint(false)
                .idempotentHint(true)
                .openWorldHint(false)
                .build();
    }

    protected abstract String title();

    final FlowGraphStore flowGraph() {
        return flowGraph;
    }

    /// @throws IllegalArgumentException when the data flows module is off
    final void requireModuleOn() {
        if (!modules.getModule(ModuleId.DATA_FLOWS).enabled()) {
            throw new IllegalArgumentException("data flows is off: enable the data-flows module to see who writes and reads topics");
        }
    }

    /// @throws IllegalArgumentException when `window` is given and is not one the flows know
    final Window window(CallToolRequest request) {
        return getOptionalArg(request, "window").map(Window::parse).orElse(DEFAULT_WINDOW);
    }

    static Map<String, FlowNode> byId(List<FlowNode> nodes) {
        Map<String, FlowNode> byId = new HashMap<>();
        nodes.forEach(node -> byId.put(node.id(), node));
        return byId;
    }

    /// The name of a node as an agent knows it: an application without a `client.id` is the unnamed client.
    static String label(FlowNode node) {
        return node.kind() == FlowNodeKind.APPLICATION && node.unidentified() ? UNNAMED_CLIENT : node.label();
    }

    /// The label of the node `id`, the id itself for a node the graph does not hold.
    static String label(Map<String, FlowNode> nodes, String id) {
        var node = nodes.get(id);
        return node == null ? id : label(node);
    }

    /// The label of the physical topic behind `topic`, `null` unless it is a virtual one.
    static @Nullable String physicalLabel(Map<String, FlowNode> nodes, FlowNode topic) {
        return topic.physical() == null ? null : label(nodes, topic.physical());
    }

    static @Nullable String time(@Nullable Instant instant) {
        return instant == null ? null : instant.toString();
    }
}
