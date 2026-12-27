package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.dataflows.FlowRecordCodec.Edge;
import io.jonasg.kawa.dataflows.FlowRecordCodec.EdgeKey;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Predicate;

/// Turns the edges a [FlowGraphStore] holds into a [FlowGraph], inferring lineage on the way. The result is
/// ordered by what it contains only, so that every replica answers the same.
final class FlowGraphBuilder {

    private static final Comparator<HeldEdge> OLDEST_FIRST = Comparator
            .comparing((HeldEdge held) -> held.edge().lastSeen())
            .thenComparing(held -> held.key().toString());

    private static final Comparator<FlowGraphEdge> EDGE_ORDER = Comparator
            .comparing(FlowGraphEdge::from)
            .thenComparing(FlowGraphEdge::to)
            .thenComparing(FlowGraphEdge::kind)
            .thenComparing(edge -> String.valueOf(edge.group()))
            .thenComparing(edge -> String.valueOf(edge.via()));

    private final Map<String, FlowNode> nodes = new HashMap<>();
    private final List<FlowGraphEdge> edges = new ArrayList<>();
    private final Map<FlowGraphEdge, Set<String>> clientIds = new HashMap<>();
    private final Map<String, String> principals = new HashMap<>();
    /// The application nodes that are Kafka Streams applications.
    private final Set<String> streamsApplications = new HashSet<>();
    /// Per application node with topics folded into it: the `client.id`s seen on those.
    private final Map<String, Set<String>> internalClientIds = new HashMap<>();

    /// An edge within retention.
    record HeldEdge(EdgeKey key, Edge edge) {
    }

    static Flows build(List<HeldEdge> held, Instant now, Window window, @Nullable String virtualCluster,
            Predicate<String> unfolded,
            Predicate<String> withoutLineage, List<String> warnings) {
        var builder = new FlowGraphBuilder();
        List<HeldEdge> visible = new ArrayList<>();
        List<HeldEdge> exact = new ArrayList<>();
        Set<Pair> transactions = new HashSet<>();
        for (HeldEdge edge : held) {
            EdgeKey key = edge.key();
            if (virtualCluster != null && !virtualCluster.equals(key.virtualCluster())) {
                continue;
            }
            // a transaction covers its pair even when it is older than the window
            if (key.to() != null) {
                transactions.add(new Pair(key.virtualCluster(), key.topic(), key.to()));
                exact.add(edge);
            }
            if (Duration.between(edge.edge().lastSeen(), now).compareTo(window.duration()) <= 0) {
                visible.add(edge);
            }
        }
        // oldest first, so that the latest traffic decides what a node looks like (a virtual topic may be repointed)
        visible.sort(OLDEST_FIRST);
        visible.forEach(builder::detectStreams);
        InternalTopics folded = InternalTopics.of(visible, builder.streamsApplications, unfolded);
        visible.forEach(edge -> builder.add(edge, folded));
        through(exact, folded).keySet().forEach(lineage -> transactions.add(lineage.pair()));
        builder.linkThrough(visible, folded);
        builder.inferLineage(visible.stream()
                .filter(edge -> !folded.contains(edge.key()) && !withoutLineage.test(edge.key().topic()))
                .toList(), transactions);
        return builder.result(warnings);
    }

    private void detectStreams(HeldEdge held) {
        if (held.edge().clientIds().stream().anyMatch(ClientIdNormalizer::isStreams)) {
            streamsApplications.add(applicationId(held.key()));
        }
    }

    /// Adds the edge and its nodes, unless it touches a folded topic: then only its application remains.
    private void add(HeldEdge held, InternalTopics folded) {
        EdgeKey key = held.key();
        if (key.to() != null && folded.contains(key)) {
            return;
        }
        String application = applicationId(key);
        if (key.to() == null) {
            nodes.put(application, new FlowNode(application, FlowNodeKind.APPLICATION,
                    key.application() == null ? key.principal() : key.application(), key.virtualCluster(), false, null,
                    key.application() == null));
            principals.put(application, key.principal());
            if (folded.contains(key)) {
                internalClientIds.computeIfAbsent(application, _ -> new HashSet<>()).addAll(held.edge().clientIds());
                return;
            }
        }
        String topic = topic(key.virtualCluster(), key.topic(), held.edge().physicalTopic());
        Instant firstSeen = held.edge().firstSeen();
        Instant lastSeen = held.edge().lastSeen();
        if (key.to() != null) {
            String target = topic(key.virtualCluster(), key.to(), key.to());
            edges.add(new FlowGraphEdge(topic, target, FlowEdgeKind.LINEAGE, firstSeen, lastSeen, null,
                    LineageBasis.TRANSACTION, application));
            return;
        }
        boolean writes = key.kind() == FlowEdgeKind.WRITES;
        var edge = new FlowGraphEdge(writes ? application : topic, writes ? topic : application, key.kind(),
                firstSeen, lastSeen, key.group(), null, null);
        edges.add(edge);
        clientIds.computeIfAbsent(edge, _ -> new HashSet<>()).addAll(held.edge().clientIds());
    }

    /// Adds the node of a topic, and of its physical topic when it is a virtual one, and returns its id.
    private String topic(String virtualCluster, String name, String physicalName) {
        String id = topicId(virtualCluster, name);
        if (name.equals(physicalName)) {
            nodes.putIfAbsent(id, new FlowNode(id, FlowNodeKind.TOPIC, name, virtualCluster, false, null, false));
        } else {
            String physical = topic(virtualCluster, physicalName, physicalName);
            nodes.put(id, new FlowNode(id, FlowNodeKind.TOPIC, name, virtualCluster, true, physical, false));
        }
        return id;
    }

    /// The lineage of an application from one topic to another by way of folded topics only, exact on every hop.
    private static Map<Inferred, Seen> through(List<HeldEdge> exact, InternalTopics folded) {
        Map<String, Map<String, List<HeldEdge>>> hops = new HashMap<>();
        for (HeldEdge held : exact) {
            hops.computeIfAbsent(applicationId(held.key()), _ -> new HashMap<>())
                    .computeIfAbsent(held.key().topic(), _ -> new ArrayList<>())
                    .add(held);
        }
        Map<Inferred, Seen> paths = new LinkedHashMap<>();
        hops.forEach((application, bySource) -> bySource.forEach((source, first) -> {
            String virtualCluster = first.getFirst().key().virtualCluster();
            if (folded.contains(virtualCluster, source)) {
                return;
            }
            Deque<Map.Entry<String, Seen>> reached = new ArrayDeque<>();
            Set<String> passed = new HashSet<>();
            for (HeldEdge hop : first) {
                if (folded.contains(virtualCluster, hop.key().to()) && passed.add(hop.key().to())) {
                    reached.add(Map.entry(hop.key().to(), Seen.of(hop.edge())));
                }
            }
            while (!reached.isEmpty()) {
                var at = reached.remove();
                for (HeldEdge hop : bySource.getOrDefault(at.getKey(), List.of())) {
                    String to = hop.key().to();
                    Seen seen = at.getValue().with(Seen.of(hop.edge()));
                    if (folded.contains(virtualCluster, to)) {
                        if (passed.add(to)) {
                            reached.add(Map.entry(to, seen));
                        }
                    } else if (!to.equals(source)) {
                        paths.merge(new Inferred(new Pair(virtualCluster, source, to), application), seen, Seen::with);
                    }
                }
            }
        }));
        return paths;
    }

    /// Adds the exact lineage that folding would otherwise cut.
    private void linkThrough(List<HeldEdge> visible, InternalTopics folded) {
        List<HeldEdge> exact = visible.stream().filter(held -> held.key().to() != null).toList();
        Set<Inferred> direct = new HashSet<>();
        exact.forEach(held -> direct.add(new Inferred(
                new Pair(held.key().virtualCluster(), held.key().topic(), held.key().to()), applicationId(held.key()))));
        through(exact, folded).forEach((lineage, seen) -> {
            if (!direct.contains(lineage)) {
                addLineage(lineage, seen, LineageBasis.TRANSACTION);
            }
        });
    }

    private void addLineage(Inferred lineage, Seen seen, LineageBasis basis) {
        String virtualCluster = lineage.pair().virtualCluster();
        // a topic reached only by way of folded ones has no node yet
        nodes.putIfAbsent(topicId(virtualCluster, lineage.pair().from()), topicNode(virtualCluster, lineage.pair().from()));
        nodes.putIfAbsent(topicId(virtualCluster, lineage.pair().to()), topicNode(virtualCluster, lineage.pair().to()));
        edges.add(new FlowGraphEdge(topicId(virtualCluster, lineage.pair().from()), topicId(virtualCluster, lineage.pair().to()),
                FlowEdgeKind.LINEAGE, seen.first(), seen.last(), null, basis, lineage.via()));
    }

    /// An identified application that reads A and writes B links A to B, unless a transaction already does.
    private void inferLineage(List<HeldEdge> visible, Set<Pair> transactions) {
        Map<Application, List<HeldEdge>> writes = new HashMap<>();
        for (HeldEdge held : visible) {
            EdgeKey key = held.key();
            if (key.kind() == FlowEdgeKind.WRITES && key.application() != null) {
                writes.computeIfAbsent(Application.of(key), _ -> new ArrayList<>()).add(held);
            }
        }
        // merged, because an application may read one topic under several groups
        Map<Inferred, Seen> inferred = new LinkedHashMap<>();
        for (HeldEdge read : visible) {
            EdgeKey key = read.key();
            if (key.kind() != FlowEdgeKind.READS || key.application() == null) {
                continue;
            }
            for (HeldEdge write : writes.getOrDefault(Application.of(key), List.of())) {
                var pair = new Pair(key.virtualCluster(), key.topic(), write.key().topic());
                if (!pair.from().equals(pair.to()) && !transactions.contains(pair)) {
                    inferred.merge(new Inferred(pair, applicationId(key)),
                            Seen.of(read.edge()).with(Seen.of(write.edge())), Seen::with);
                }
            }
        }
        inferred.forEach((lineage, seen) -> addLineage(lineage, seen, LineageBasis.INFERRED));
    }

    private Flows result(List<String> warnings) {
        List<FlowGraphEdge> sorted = edges.stream().sorted(EDGE_ORDER).toList();
        Map<String, FlowNode> used = new TreeMap<>();
        // an application stays when folding left it without edges
        internalClientIds.keySet().forEach(application -> use(application, used));
        for (FlowGraphEdge edge : sorted) {
            use(edge.from(), used);
            use(edge.to(), used);
        }
        return new Flows(new FlowGraph(List.copyOf(used.values()), sorted, List.copyOf(warnings)), clientIds, internalClientIds, principals);
    }

    /// Puts a node and, for a virtual topic, its physical topic in `used`.
    private void use(String id, Map<String, FlowNode> used) {
        FlowNode node = nodes.get(id);
        if (node != null && used.putIfAbsent(id, node) == null && node.physical() != null) {
            use(node.physical(), used);
        }
    }

    private static String topicId(String virtualCluster, String name) {
        return "topic:" + virtualCluster + ":" + name;
    }

    private static FlowNode topicNode(String virtualCluster, String name) {
        return new FlowNode(topicId(virtualCluster, name), FlowNodeKind.TOPIC, name, virtualCluster, false, null, false);
    }

    static String applicationId(EdgeKey key) {
        return applicationId(key.virtualCluster(), key.principal(), key.application());
    }

    private static String applicationId(String virtualCluster, String principal, @Nullable String application) {
        return application == null
                ? "unidentified:" + virtualCluster + ":" + principal
                : "app:" + virtualCluster + ":" + principal + ":" + application;
    }

    private record Pair(String virtualCluster, String from, String to) {
    }

    private record Application(String virtualCluster, String principal, @Nullable String application) {

        private static Application of(EdgeKey key) {
            return new Application(key.virtualCluster(), key.principal(), key.application());
        }
    }

    private record Inferred(Pair pair, String via) {
    }

    private record Seen(Instant first, Instant last) {

        private static Seen of(Edge edge) {
            return new Seen(edge.firstSeen(), edge.lastSeen());
        }

        /// From the earliest first sighting to the latest last one.
        private Seen with(Seen other) {
            return new Seen(first.isBefore(other.first) ? first : other.first, last.isAfter(other.last) ? last : other.last);
        }
    }
}
