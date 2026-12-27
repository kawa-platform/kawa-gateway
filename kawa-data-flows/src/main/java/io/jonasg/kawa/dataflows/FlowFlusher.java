package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.dataflows.FlowRecordCodec.Edge;
import io.jonasg.kawa.dataflows.FlowRecordCodec.EdgeKey;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

/// Decides what one gateway instance writes to the flows topic. Every decision compares against what the
/// [FlowGraphStore] read back from the topic, so whatever never reached the topic is written again. Sending is
/// the caller's job.
public final class FlowFlusher {

    private static final Logger log = LoggerFactory.getLogger(FlowFlusher.class);

    /// How far `lastSeen` moves before an edge record is written again.
    private static final Duration LAST_SEEN_PRECISION = Duration.ofMinutes(5);
    private static final int MAX_CLIENT_IDS = 10;

    private final FlowGraphStore store;
    private final Counter errors;
    /// When each edge of the snapshot was first flushed, kept for those whose write has not reached the topic.
    private final Map<EdgeKey, Instant> firstSeen = new HashMap<>();

    public FlowFlusher(FlowGraphStore store, MeterRegistry registry) {
        this.store = store;
        this.errors = registry.counter("kawa.flows.flush.errors");
    }

    /// The records to write, given every edge seen so far. To be called periodically. Nothing is returned until
    /// the store has read the topic to the end.
    public synchronized List<FlowRecord> flush(List<FlowEdge> snapshot) {
        Map<EdgeKey, FlowEdge> current = new LinkedHashMap<>();
        for (FlowEdge edge : snapshot) {
            var key = new EdgeKey(edge.virtualCluster(), edge.kind(), edge.principal(), edge.application(), edge.topic(),
                    edge.group(), edge.to());
            current.put(key, edge);
            firstSeen.putIfAbsent(key, edge.lastSeen());
        }
        firstSeen.keySet().retainAll(current.keySet());
        if (!store.caughtUp()) {
            return List.of();
        }
        Instant now = store.now();
        Duration retention = store.retention();
        Map<EdgeKey, FlowRecord> records = new LinkedHashMap<>();
        current.forEach((key, edge) -> writeEdge(key, edge, now, retention, records));
        // edges past retention: any instance removes them
        for (EdgeKey key : store.edgesLastSeenBefore(now.minus(retention))) {
            records.putIfAbsent(key, new FlowRecord(FlowRecordCodec.encodeKey(key), null));
        }
        return new ArrayList<>(records.values());
    }

    /// Counts records that did not reach the topic. They are not retried: the next flush writes what still differs.
    public void failed(Exception e) {
        errors.increment();
        log.debug("Could not write to the flows topic", e);
    }

    private void writeEdge(EdgeKey key, FlowEdge own, Instant now, Duration retention, Map<EdgeKey, FlowRecord> records) {
        if (Duration.between(own.lastSeen(), now).compareTo(retention) > 0) {
            return;
        }
        Edge stored = store.edge(key);
        if (stored == null ? store.full() : own.lastSeen().isBefore(stored.lastSeen().plus(LAST_SEEN_PRECISION))) {
            return;
        }
        Instant first = firstSeen.get(key);
        Instant lastSeen = own.lastSeen();
        var clientIds = new LinkedHashSet<>(own.clientIds().stream().sorted().toList());
        int hosts = own.hosts();
        if (stored != null) {
            first = stored.firstSeen().isBefore(first) ? stored.firstSeen() : first;
            lastSeen = stored.lastSeen().isAfter(lastSeen) ? stored.lastSeen() : lastSeen;
            clientIds.addAll(stored.clientIds());
            hosts = Math.max(hosts, stored.hosts());
        }
        var edge = new Edge(first, lastSeen, own.physicalTopic(), clientIds.stream().limit(MAX_CLIENT_IDS).toList(), hosts);
        records.put(key, new FlowRecord(FlowRecordCodec.encodeKey(key), FlowRecordCodec.encodeEdge(key, edge)));
    }
}
