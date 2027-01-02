package io.jonasg.kawa.rbac;

import org.apache.kafka.common.Uuid;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/// Per-request state for Metadata authorization: remembers which specifically-named topics were
/// denied, so the response can be reconstructed with an UNKNOWN_TOPIC_OR_PARTITION entry per
/// denied topic once the broker replies for the authorized ones, and which virtual topic ids were denied
/// and left out of the request, so each can be answered as unknown.
final class MetadataAuthState {

    private final List<String> deniedTopics = new ArrayList<>();

    private final Set<Uuid> deniedIds = new HashSet<>();

    void recordDeniedId(Uuid topicId) {
        deniedIds.add(topicId);
    }

    Set<Uuid> deniedIds() {
        return deniedIds;
    }

    void recordDenied(String topic) {
        deniedTopics.add(topic);
    }

    List<String> deniedTopics() {
        return List.copyOf(deniedTopics);
    }
}
