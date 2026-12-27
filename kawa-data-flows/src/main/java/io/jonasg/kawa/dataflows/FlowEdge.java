package io.jonasg.kawa.dataflows;

import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.Set;

/// What one application of a principal wrote to or read from one topic, since the gateway started, or moved from one
/// topic to another in transactions. An edge is identified by its kind, virtual cluster, principal, application,
/// topic, target and group.
///
/// @param application   the normalized `client.id` ([ClientIdNormalizer]); when the client set none of its own, the
///                      group of a read, else `null`
/// @param topic         the topic name the client used; the source of lineage
/// @param to            the target topic of lineage, by the name the client used, else `null`
/// @param group         the consumer group behind a read, `null` on writes and when none is known
/// @param physicalTopic the topic on the broker, equal to `topic` unless that is a virtual topic
/// @param clientIds     the raw `client.id`s seen
/// @param hosts         the number of distinct client hosts seen
public record FlowEdge(
        FlowEdgeKind kind,
        String virtualCluster,
        String principal,
        @Nullable String application,
        String topic,
        @Nullable String to,
        @Nullable String group,
        String physicalTopic,
        Instant lastSeen,
        Set<String> clientIds,
        int hosts
) {

    /// Whether the edge belongs to the principal's unidentified application.
    public boolean unidentified() {
        return application == null;
    }
}
