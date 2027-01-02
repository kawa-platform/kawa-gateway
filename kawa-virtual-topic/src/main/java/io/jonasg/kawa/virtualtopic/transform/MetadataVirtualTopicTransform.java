package io.jonasg.kawa.virtualtopic.transform;

import io.jonasg.kawa.core.GatewayContext;
import io.jonasg.kawa.core.cluster.MetadataCache;
import io.jonasg.kawa.virtualtopic.VirtualTopicManager;
import io.jonasg.kawa.virtualtopic.VirtualTopicState;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.protocol.Errors;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Set;

/// Translates Metadata: the broker knows neither virtual names nor virtual topic ids.
///
/// A lookup by topic id (v12) is answered per id, as a broker does, which ignores the names once a request has an
/// id. A virtual topic's id is forwarded as the id of its physical topic. The response then holds an entry for each
/// virtual topic id asked for, and the physical topic only when its own id was asked for. A virtual topic id the
/// broker cannot answer, and the id of a physical topic whose name means a virtual topic, are unknown.
public final class MetadataVirtualTopicTransform
        implements VirtualTopicTransform<MetadataRequestData, MetadataResponseData> {

    private final VirtualTopicManager virtualTopics;

    private final MetadataCache cluster;

    /// A transform that knows no topic ids, so no virtual topic can be looked up by its id.
    public MetadataVirtualTopicTransform(VirtualTopicManager virtualTopics) {
        this(virtualTopics, new MetadataCache());
    }

    /// @param cluster resolves the id of the physical topic behind a virtual topic id
    public MetadataVirtualTopicTransform(VirtualTopicManager virtualTopics, MetadataCache cluster) {
        this.virtualTopics = virtualTopics;
        this.cluster = cluster;
    }

    @Override
    public short apiKey() {
        return 3;
    }

    @Override
    public void onRequest(
            GatewayContext context,
            MetadataRequestData data
    ) {
        if (data.topics() == null) {
            return;
        }
        VirtualTopicState state = VirtualTopicState.from(context);
        Set<String> requested = new HashSet<>();
        for (MetadataRequestData.MetadataRequestTopic topic : data.topics()) {
            // An entry with an id is answered by that id: its name, if any, asks for nothing.
            if (hasId(topic)) {
                // Before v12 the broker rejects ids, and its error must not name the physical one.
                if (state.apiVersion() >= 12) {
                    translateId(state, topic);
                }
                continue;
            }
            if (topic.name() == null) {
                continue;
            }
            requested.add(topic.name());
            topic.setName(virtualTopics.toPhysical(topic.name()));
        }
        // The physical topic and a virtual topic on it (or two of its virtual topics) are one broker topic.
        // Entries with an id are told apart by it, as they usually share an empty or null name.
        Set<Object> forwarded = new HashSet<>();
        data.topics().removeIf(topic -> !forwarded.add(hasId(topic) ? topic.topicId() : topic.name()));
        state.requestedTopics(requested);
    }

    @Override
    public void onResponse(
            GatewayContext context,
            MetadataResponseData data
    ) {
        // Each entry is answered under exactly the names the client asked for (all of them when it asked for
        // every topic), minus the ones authorization hid. Iterate a copy, since this adds to data.topics().
        VirtualTopicState state = VirtualTopicState.from(context);
        if (!state.askedTopicIds().isEmpty()) {
            answerByTopicId(state, data);
            return;
        }
        for (MetadataResponseData.MetadataResponseTopic topic : new ArrayList<>(data.topics())) {
            // Entries the gateway answered itself (see VirtualTopicState#keepName) keep the name the client used.
            // An entry without a name (an id the broker does not know) has nothing to rename.
            if (state.keepsName(topic) || topic.name() == null || !virtualTopics.hasVirtualTopic(topic.name())) {
                continue;
            }
            String physical = topic.name();
            Uuid physicalId = topic.topicId();
            // A set: a virtual topic may carry the name of its physical topic.
            Set<String> names = new LinkedHashSet<>();
            names.add(physical);
            names.addAll(virtualTopics.toVirtual(physical));
            names.removeIf(name -> state.isHidden(name) || !state.wasRequested(name));
            if (names.isEmpty()) {
                data.topics().remove(topic);
                continue;
            }
            String first = names.iterator().next();
            names.remove(first);
            for (String name : names) {
                data.topics().add(new MetadataResponseData.MetadataResponseTopic()
                        .setName(name)
                        .setTopicId(topicId(name, physical, physicalId))
                        .setIsInternal(topic.isInternal())
                        .setPartitions(topic.partitions()));
            }
            topic.setName(first);
            topic.setTopicId(topicId(first, physical, physicalId));
        }
    }

    private void translateId(VirtualTopicState state, MetadataRequestData.MetadataRequestTopic topic) {
        Uuid asked = topic.topicId();
        state.askTopicId(asked);
        var virtual = state.virtualTopicWithId(asked, () -> virtualTopics.findById(asked, cluster));
        if (virtual.isPresent()) {
            state.translateTopicId(virtual.get());
            topic.setTopicId(virtual.get().physicalId());
        } else {
            state.forwardTopicId(asked);
        }
    }

    private void answerByTopicId(VirtualTopicState state, MetadataResponseData data) {
        var answers = new ArrayList<MetadataResponseData.MetadataResponseTopic>();
        var answeredVirtualIds = new HashSet<Uuid>();
        var unknownIds = new HashSet<Uuid>();
        for (MetadataResponseData.MetadataResponseTopic topic : new ArrayList<>(data.topics())) {
            data.topics().remove(topic);
            if (state.keepsName(topic)) {
                answers.add(topic);
                continue;
            }
            Uuid id = topic.topicId();
            if (topic.errorCode() == Errors.UNKNOWN_TOPIC_ID.code()) {
                if (state.askedTopicIds().contains(id)) {
                    unknownIds.add(id);
                }
                continue;
            }
            for (var virtual : state.translatedTopicIds()) {
                if (virtual.physicalId().equals(id)) {
                    answers.add(topic.duplicate().setName(virtual.name()).setTopicId(virtual.id()));
                    answeredVirtualIds.add(virtual.id());
                }
            }
            // The physical topic only for its own id, and not when authorization hid it.
            if (state.forwardsTopicId(id) && !state.isHidden(topic.name())) {
                if (virtualTopics.virtualTopic(topic.name()).isPresent()) {
                    unknownIds.add(id);
                } else {
                    answers.add(topic);
                }
            }
        }
        for (var virtual : state.translatedTopicIds()) {
            if (!answeredVirtualIds.contains(virtual.id())) {
                unknownIds.add(virtual.id());
            }
        }
        answers.forEach(data.topics()::add);
        state.answerAsUnknown(data, unknownIds);
    }

    private static boolean hasId(MetadataRequestData.MetadataRequestTopic topic) {
        return !Uuid.ZERO_UUID.equals(topic.topicId());
    }

    private Uuid topicId(String name, String physical, Uuid physicalId) {
        return virtualTopics.virtualTopic(name)
                .filter(virtual -> virtual.physical().equals(physical))
                .map(_ -> VirtualTopicManager.topicId(name, physicalId))
                .orElse(physicalId);
    }
}
