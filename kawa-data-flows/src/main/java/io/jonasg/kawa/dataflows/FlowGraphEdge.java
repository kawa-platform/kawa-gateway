package io.jonasg.kawa.dataflows;

import org.jspecify.annotations.Nullable;

import java.time.Instant;

/// A flow from one [FlowNode] to another.
///
/// @param from  the node id the records come from
/// @param to    the node id the records go to
/// @param group the consumer group of a read, when known
/// @param basis how a lineage edge is known, otherwise `null`
/// @param via   the node id of the application behind a lineage edge, otherwise `null`
public record FlowGraphEdge(
        String from,
        String to,
        FlowEdgeKind kind,
        @Nullable Instant firstSeen,
        @Nullable Instant lastSeen,
        @Nullable String group,
        @Nullable LineageBasis basis,
        @Nullable String via
) {
}
