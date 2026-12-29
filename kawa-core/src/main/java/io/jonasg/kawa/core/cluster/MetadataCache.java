package io.jonasg.kawa.core.cluster;

import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/// Thread-safe cache of the physical cluster topology, populated from decoded broker
/// Metadata responses. Used by the router to pick the leader broker for a partition.
public final class MetadataCache {

    /// The oldest view that still counts as current: three metadata refreshes (10 s each).
    public static final Duration MAX_VIEW_AGE = Duration.ofSeconds(30);

    private final Map<String, TopicMetadata> topics = new ConcurrentHashMap<>();
    private final Map<Integer, BrokerNode> brokers = new ConcurrentHashMap<>();
    private volatile Map<String, UUID> topicIdByName = Map.of();
    private volatile Map<UUID, String> topicNameById = Map.of();
    private volatile @Nullable String clusterId;
    private volatile @Nullable Long refreshedAtNanos;

    public void update(MetadataSnapshot snapshot) {
        topics.clear();
        topics.putAll(snapshot.topics());
        // Replaced as a whole, so a lookup during a refresh never misses a topic both snapshots know.
        var identified = snapshot.topics().values().stream().filter(topic -> topic.topicId() != null).toList();
        topicIdByName = identified.stream().collect(Collectors.toUnmodifiableMap(TopicMetadata::name, TopicMetadata::topicId));
        topicNameById = identified.stream().collect(Collectors.toUnmodifiableMap(TopicMetadata::topicId, TopicMetadata::name));
        brokers.clear();
        brokers.putAll(snapshot.brokers());
        clusterId = snapshot.clusterId();
        refreshedAtNanos = System.nanoTime();
    }

    /// Kafka's own id of the cluster, or empty if the cache has never been updated or the brokers gave none.
    public Optional<String> clusterId() {
        return Optional.ofNullable(clusterId);
    }

    /// Time since the last [#update], or empty if the cache has never been updated.
    public Optional<Duration> timeSinceLastRefresh() {
        Long refreshedAt = refreshedAtNanos;
        return refreshedAt == null ? Optional.empty() : Optional.of(Duration.ofNanos(System.nanoTime() - refreshedAt));
    }

    /// Broker id leading `partition` of `physicalTopic`, or `-1` if unknown.
    public int leaderFor(
            String physicalTopic,
            int partition
    ) {
        TopicMetadata topic = topics.get(physicalTopic);
        if (topic == null) {
            return -1;
        }
        for (PartitionMetadata metadata : topic.partitions()) {
            if (metadata.index() == partition) {
                return metadata.leaderId();
            }
        }
        return -1;
    }

    /// Broker id leading any partition of `physicalTopic`, or `-1` if unknown.
    public int leaderForAny(String physicalTopic) {
        TopicMetadata topic = topics.get(physicalTopic);
        if (topic == null || topic.partitions().isEmpty()) {
            return -1;
        }
        return topic.partitions().getFirst().leaderId();
    }

    /// The id of `physicalTopic`, or empty if the topic is unknown or has none.
    public Optional<UUID> topicId(String physicalTopic) {
        return Optional.ofNullable(topicIdByName.get(physicalTopic));
    }

    /// The name of the topic with id `topicId`, or empty if unknown.
    public Optional<String> topicName(UUID topicId) {
        return Optional.ofNullable(topicNameById.get(topicId));
    }

    public BrokerNode broker(int brokerId) {
        return brokers.get(brokerId);
    }

    /// Whether the cache knows `physicalTopic`.
    public boolean contains(String physicalTopic) {
        return topics.containsKey(physicalTopic);
    }

    /// Number of partitions for `physicalTopic`, or `0` if unknown.
    public int partitionCount(String physicalTopic) {
        TopicMetadata topic = topics.get(physicalTopic);
        return topic == null ? 0 : topic.partitions().size();
    }

    /// Replication factor (replica count per partition) for `physicalTopic`, or `0` if unknown.
    public int replicationFactor(String physicalTopic) {
        TopicMetadata topic = topics.get(physicalTopic);
        if (topic == null || topic.partitions().isEmpty()) {
            return 0;
        }
        return topic.partitions().getFirst().replicas().size();
    }

    public Collection<BrokerNode> brokers() {
        return brokers.values();
    }

    public Collection<TopicMetadata> topics() {
        return topics.values();
    }
}
