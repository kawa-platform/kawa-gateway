package io.jonasg.kawa.dataflows;

import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/// A [FlowGraph] with who is behind its applications.
public final class Flows {

    private static final int MAX_IDENTITIES = 10;

    private final FlowGraph graph;
    private final Map<FlowGraphEdge, Set<String>> clientIds;
    /// The `client.id`s an application node used on the topics folded into it.
    private final Map<String, Set<String>> internalClientIds;
    private final Map<String, String> principals;

    Flows(FlowGraph graph, Map<FlowGraphEdge, Set<String>> clientIds, Map<String, Set<String>> internalClientIds,
            Map<String, String> principals) {
        this.graph = graph;
        this.clientIds = clientIds;
        this.internalClientIds = internalClientIds;
        this.principals = principals;
    }

    public FlowGraph graph() {
        return graph;
    }

    /// The principal behind an application node of the graph, `null` for any other node.
    public @Nullable String principal(String node) {
        return principals.get(node);
    }

    /// The identities behind each application node that `edges` touch, taken from those edges and from the
    /// topics folded into the node: at most ten per node.
    public Map<String, List<FlowIdentity>> identities(Collection<FlowGraphEdge> edges) {
        Map<String, Set<String>> seen = new HashMap<>();
        for (FlowGraphEdge edge : edges) {
            Set<String> ids = clientIds.getOrDefault(edge, Set.of());
            for (String node : List.of(edge.from(), edge.to())) {
                if (principals.containsKey(node)) {
                    seen.computeIfAbsent(node, _ -> new TreeSet<>()).addAll(ids);
                }
            }
        }
        internalClientIds.forEach((node, ids) -> seen.computeIfAbsent(node, _ -> new TreeSet<>()).addAll(ids));
        Map<String, List<FlowIdentity>> identities = new HashMap<>();
        seen.forEach((node, ids) -> {
            var of = new ArrayList<FlowIdentity>();
            ids.stream().limit(MAX_IDENTITIES).forEach(id -> of.add(new FlowIdentity(principals.get(node), id)));
            identities.put(node, of);
        });
        return identities;
    }
}
