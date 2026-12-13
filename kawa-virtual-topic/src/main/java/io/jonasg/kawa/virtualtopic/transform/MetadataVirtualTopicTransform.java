package io.jonasg.kawa.virtualtopic.transform;

import io.jonasg.kawa.core.GatewayContext;
import io.jonasg.kawa.virtualtopic.VirtualTopicManager;
import io.jonasg.kawa.virtualtopic.VirtualTopicState;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.MetadataResponseData;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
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
            List<String> names = new ArrayList<>();
            names.add(topic.name());
            names.addAll(virtualTopics.toVirtual(topic.name()));
            names.removeIf(name -> state.isHidden(name) || !state.wasRequested(name));
            if (names.isEmpty()) {
                data.topics().remove(topic);
                continue;
            }
            for (String name : names.subList(1, names.size())) {
                data.topics().add(new MetadataResponseData.MetadataResponseTopic()
                        .setName(name)
                        .setTopicId(topic.topicId())
                        .setIsInternal(topic.isInternal())
                        .setPartitions(topic.partitions()));
            }
            topic.setName(names.getFirst());
        }
    }
}
