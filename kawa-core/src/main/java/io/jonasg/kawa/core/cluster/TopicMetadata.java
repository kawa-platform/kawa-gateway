package io.jonasg.kawa.core.cluster;

import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.UUID;

/// @param name       physical topic name
/// @param partitions partition metadata
/// @param topicId    the broker's topic id, `null` when the broker reports none
public record TopicMetadata(String name, List<PartitionMetadata> partitions, @Nullable UUID topicId) {

    public TopicMetadata(
            String name,
            List<PartitionMetadata> partitions
    ) {
        this(name, partitions, null);
    }

    public static TopicMetadata of(
            String name,
            List<PartitionMetadata> partitions
    ) {
        return new TopicMetadata(name, partitions);
    }
}
