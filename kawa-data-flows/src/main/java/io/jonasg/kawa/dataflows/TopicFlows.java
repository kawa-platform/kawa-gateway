package io.jonasg.kawa.dataflows;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;

/// Who writes and reads one topic, and what is affected further downstream. A physical topic is also written and read
/// through the virtual topics on it; a virtual topic stands for itself.
///
/// @param writers             the edges writing the topic
/// @param readers             the edges reading the topic
/// @param writingApplications the number of distinct applications writing it
/// @param readingApplications the number of distinct applications reading it
/// @param downstream          chains of node ids: a reader, a topic it writes, a reader of that topic's records, and so on
/// @param downstreamTruncated whether chains were left out of `downstream`
public record TopicFlows(
        List<FlowGraphEdge> writers,
        List<FlowGraphEdge> readers,
        int writingApplications,
        int readingApplications,
        List<List<String>> downstream,
        boolean downstreamTruncated
) {

    public static final int MAX_CHAINS = 100;

    /// @param hops how many topics a downstream chain may pass through
    public static TopicFlows of(FlowGraph graph, String topic, int hops) {
        // one per virtual cluster that has a topic of this name
        Set<String> ids = new HashSet<>();
        // the physical topic behind each virtual one
        Map<String, String> physical = new HashMap<>();
        for (FlowNode node : graph.nodes()) {
            if (node.kind() == FlowNodeKind.TOPIC && node.label().equals(topic)) {
                ids.add(node.id());
            }
            if (node.physical() != null) {
                physical.put(node.id(), node.physical());
            }
        }
        Predicate<String> asked = name -> ids.contains(name) || ids.contains(physical.get(name));
        List<FlowGraphEdge> writers = new ArrayList<>();
        List<FlowGraphEdge> readers = new ArrayList<>();
        Map<String, Set<String>> written = new HashMap<>();
        // by physical topic: whatever name records are written under, they reach every reader of the physical topic
        Map<String, Set<String>> readBy = new HashMap<>();
        Set<String> writingApplications = new TreeSet<>();
        Set<String> readingApplications = new TreeSet<>();
        for (FlowGraphEdge edge : graph.edges()) {
            if (edge.kind() == FlowEdgeKind.WRITES) {
                written.computeIfAbsent(edge.from(), _ -> new TreeSet<>()).add(edge.to());
                if (asked.test(edge.to())) {
                    writers.add(edge);
                    writingApplications.add(edge.from());
                }
            } else if (edge.kind() == FlowEdgeKind.READS) {
                readBy.computeIfAbsent(physical.getOrDefault(edge.from(), edge.from()), _ -> new TreeSet<>()).add(edge.to());
                if (asked.test(edge.from())) {
                    readers.add(edge);
                    readingApplications.add(edge.to());
                }
            }
        }
        var downstream = new Downstream(written, readBy, physical, asked);
        for (String reader : readingApplications) {
            var chain = new LinkedHashSet<String>();
            chain.add(reader);
            downstream.extend(chain, reader, hops);
        }
        return new TopicFlows(writers, readers, writingApplications.size(), readingApplications.size(), downstream.chains,
                downstream.truncated);
    }

    /// Walks the chains, stopping at [#MAX_CHAINS].
    private static final class Downstream {

        private final Map<String, Set<String>> written;
        private final Map<String, Set<String>> readBy;
        private final Map<String, String> physical;
        private final Predicate<String> asked;
        private final List<List<String>> chains = new ArrayList<>();
        private boolean truncated;

        private Downstream(Map<String, Set<String>> written, Map<String, Set<String>> readBy, Map<String, String> physical,
                Predicate<String> asked) {
            this.written = written;
            this.readBy = readBy;
            this.physical = physical;
            this.asked = asked;
        }

        /// Adds every chain that continues `chain` beyond `application`, and tells whether there was one.
        private boolean extend(LinkedHashSet<String> chain, String application, int hops) {
            boolean extended = false;
            for (String topic : written.getOrDefault(application, Set.of())) {
                // a chain must not come back to the topic asked about, nor to a node it passed
                if (truncated || asked.test(topic) || !chain.add(topic)) {
                    continue;
                }
                extended = true;
                boolean read = false;
                for (String reader : readBy.getOrDefault(physical.getOrDefault(topic, topic), Set.of())) {
                    if (!truncated && chain.add(reader)) {
                        read = true;
                        if (hops == 1 || !extend(chain, reader, hops - 1)) {
                            add(chain);
                        }
                        chain.remove(reader);
                    }
                }
                if (!read) {
                    add(chain);
                }
                chain.remove(topic);
            }
            return extended;
        }

        private void add(LinkedHashSet<String> chain) {
            if (chains.size() < MAX_CHAINS) {
                chains.add(List.copyOf(chain));
            } else {
                truncated = true;
            }
        }
    }
}
