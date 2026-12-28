package io.jonasg.kawa.virtualtopic.transform;

import io.jonasg.kawa.core.GatewayContext;
import io.jonasg.kawa.virtualtopic.VirtualTopicManager;
import io.jonasg.kawa.virtualtopic.VirtualTopicState;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.MetadataResponseData;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Set;

public final class MetadataVirtualTopicTransform
        implements VirtualTopicTransform<MetadataRequestData, MetadataResponseData> {

    private final VirtualTopicManager virtualTopics;

    public MetadataVirtualTopicTransform(VirtualTopicManager virtualTopics) {
        this.virtualTopics = virtualTopics;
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
        Set<String> requested = new HashSet<>();
        for (MetadataRequestData.MetadataRequestTopic topic : data.topics()) {
            requested.add(topic.name());
            topic.setName(virtualTopics.toPhysical(topic.name()));
        }
        // The physical topic and a virtual topic on it (or two of its virtual topics) are one broker topic.
        Set<String> forwarded = new HashSet<>();
        data.topics().removeIf(topic -> !forwarded.add(topic.name()));
        VirtualTopicState.from(context).requestedTopics(requested);
    }

    @Override
    public void onResponse(
            GatewayContext context,
            MetadataResponseData data
    ) {
        // Each entry is answered under exactly the names the client asked for (all of them when it asked for
        // every topic), minus the ones authorization hid. Iterate a copy, since this adds to data.topics().
        VirtualTopicState state = VirtualTopicState.from(context);
        for (MetadataResponseData.MetadataResponseTopic topic : new ArrayList<>(data.topics())) {
            // Entries the gateway answered itself (see VirtualTopicState#keepName) keep the name the client used.
            if (state.keepsName(topic) || !virtualTopics.hasVirtualTopic(topic.name())) {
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

    private Uuid topicId(String name, String physical, Uuid physicalId) {
        return virtualTopics.virtualTopic(name)
                .filter(virtual -> virtual.physical().equals(physical))
                .map(_ -> VirtualTopicManager.topicId(name, physicalId))
                .orElse(physicalId);
    }
}
