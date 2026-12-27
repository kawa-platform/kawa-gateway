package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.dataflows.FlowRecordCodec.Edge;
import io.jonasg.kawa.dataflows.FlowRecordCodec.EdgeKey;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import java.util.function.Supplier;

/// The flow graph as the flows topic describes it, the same on every replica that has read the topic. Records are
/// applied by one reader while any thread reads the graph; neither is on the hot path, so a lock is enough.
public final class FlowGraphStore {

    private static final Logger log = LoggerFactory.getLogger(FlowGraphStore.class);

    private static final int MAX_EDGES = 50_000;
    /// Besides those starting with `__`.
    private static final Set<String> SYSTEM_TOPICS = Set.of("_schemas", "connect-configs", "connect-offsets", "connect-status");

    private final Clock clock;
    private final Supplier<Duration> retention;
    private final Map<EdgeKey, Edge> edges = new HashMap<>();
    private final AtomicLong ignored = new AtomicLong();
    private long dropped;
    private boolean caughtUp;

    public FlowGraphStore(Clock clock, Supplier<Duration> retention) {
        this.clock = clock;
        this.retention = retention;
    }

    /// Applies one record of the flows topic; a `null` value is a tombstone. A record that is not understood is
    /// counted and otherwise ignored.
    public void accept(String key, @Nullable String value) {
        try {
            EdgeKey parsed = FlowRecordCodec.key(key);
            applyEdge(parsed, value == null ? null : FlowRecordCodec.edge(parsed, value));
        } catch (RuntimeException e) {
            ignored.incrementAndGet();
            log.debug("ignoring flows record with key {}", key, e);
        }
    }

    /// How many records were not understood.
    public long ignoredRecords() {
        return ignored.get();
    }

    public synchronized void clear() {
        edges.clear();
        dropped = 0;
        caughtUp = false;
    }

    /// Tells that the flows topic has been read to the end, so that this instance may write to it.
    public synchronized void markCaughtUp() {
        caughtUp = true;
    }

    synchronized boolean caughtUp() {
        return caughtUp;
    }

    Duration retention() {
        return retention.get();
    }

    synchronized @Nullable Edge edge(EdgeKey key) {
        return edges.get(key);
    }

    /// Whether a new edge would not be held.
    synchronized boolean full() {
        return edges.size() >= MAX_EDGES;
    }

    synchronized List<EdgeKey> edgesLastSeenBefore(Instant cutoff) {
        return edges.entrySet().stream()
                .filter(entry -> entry.getValue().lastSeen().isBefore(cutoff))
                .map(Map.Entry::getKey)
                .toList();
    }

    /// The time the graph is read at: what windows and retention are measured against.
    public Instant now() {
        return clock.instant();
    }

    /// The flows seen within `window`. Kafka Streams internal topics are folded into their
    /// application, and the topics Kafka and its tools keep for themselves are left out.
    ///
    /// @param virtualCluster only the flows of this virtual cluster, all of them when `null`
    public Flows flows(Window window, @Nullable String virtualCluster) {
        return flows(window, virtualCluster, null);
    }

    /// The flows to tell who writes and reads `topic`: it is part of them, and a topic of its own, even when it is an
    /// internal or a system one.
    public Flows flowsAround(Window window, String topic) {
        return flows(window, null, topic);
    }

    private static boolean isSystemTopic(String topic) {
        return topic.startsWith("__") || SYSTEM_TOPICS.contains(topic);
    }

    /// @param asked the topic asked about by name, which is never left out nor folded
    private Flows flows(Window window, @Nullable String virtualCluster, @Nullable String asked) {
        // naming a system topic brings back who writes and reads it, never lineage through it
        Predicate<String> system = FlowGraphStore::isSystemTopic;
        Instant now = clock.instant();
        Duration kept = retention.get();
        List<FlowGraphBuilder.HeldEdge> held = new ArrayList<>();
        List<String> warnings = new ArrayList<>();
        synchronized (this) {
            edges.forEach((key, edge) -> {
                boolean left = key.to() == null
                        ? system.test(key.topic()) && !key.topic().equals(asked)
                        : system.test(key.topic()) || system.test(key.to());
                if (!left && Duration.between(edge.lastSeen(), now).compareTo(kept) <= 0) {
                    held.add(new FlowGraphBuilder.HeldEdge(key, edge));
                }
            });
            if (dropped > 0) {
                warnings.add(dropped + " edge records were dropped: the flow graph holds at most " + MAX_EDGES + " edges");
            }
        }
        return FlowGraphBuilder.build(held, now, window, virtualCluster, topic -> topic.equals(asked), system, warnings);
    }

    private synchronized void applyEdge(EdgeKey key, @Nullable Edge edge) {
        if (edge == null) {
            edges.remove(key);
        } else if (edges.size() < MAX_EDGES || edges.containsKey(key)) {
            edges.put(key, edge);
        } else {
            dropped++;
        }
    }
}
