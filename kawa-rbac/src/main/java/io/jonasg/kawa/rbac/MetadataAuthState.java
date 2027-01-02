package io.jonasg.kawa.rbac;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.protocol.Errors;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/// Per-request state for Metadata authorization: the entries the gateway answers itself (denied names and
/// entries without a name), which go into the response once the broker replies for the other ones, and which
/// virtual topic ids were denied and left out of the request, so each can be answered as unknown.
final class MetadataAuthState {

    private final List<MetadataResponseData.MetadataResponseTopic> answers = new ArrayList<>();

    private final Set<Uuid> deniedIds = new HashSet<>();

    void recordDeniedId(Uuid topicId) {
        deniedIds.add(topicId);
    }

    Set<Uuid> deniedIds() {
        return deniedIds;
    }

    void answer(String name, Errors error) {
        answers.add(new MetadataResponseData.MetadataResponseTopic()
                .setName(name)
                .setErrorCode(error.code()));
    }

    List<MetadataResponseData.MetadataResponseTopic> answers() {
        return answers;
    }
}
