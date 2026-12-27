package io.jonasg.kawa.dataflows;

/// What an edge of the flow graph says: an application writes to or reads from a topic, or records of one topic
/// end up in another (lineage). A lineage [FlowEdge] comes from transactions.
public enum FlowEdgeKind {
    WRITES,
    READS,
    LINEAGE
}
