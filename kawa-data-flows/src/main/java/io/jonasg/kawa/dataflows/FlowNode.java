package io.jonasg.kawa.dataflows;

import org.jspecify.annotations.Nullable;

/// A topic or an application of a [FlowGraph].
///
/// @param virtual      whether this is a virtual topic
/// @param physical     the node id of a virtual topic's physical topic, otherwise `null`
/// @param unidentified whether this is a principal's application that set no `client.id` of its own
public record FlowNode(
        String id,
        FlowNodeKind kind,
        String label,
        String virtualCluster,
        boolean virtual,
        @Nullable String physical,
        boolean unidentified
) {
}
