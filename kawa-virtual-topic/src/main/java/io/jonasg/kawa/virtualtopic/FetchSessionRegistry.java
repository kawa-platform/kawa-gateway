package io.jonasg.kawa.virtualtopic;

import org.apache.kafka.common.TopicPartition;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/// Tracks, per active fetch session (KIP-227, Fetch v7+), the name the client used for every
/// topic involving virtual topics - the virtual name, or the physical name for a topic behind one
/// that is fetched directly - and the session's
/// partitions in the session with the offset the client last fetched each at, which an incremental
/// fetch leaves out while it does not change.
///
/// Incremental session fetches omit the topics list once a partition is caught up, so the
/// per-request [VirtualTopicState] is empty and the response transform has nothing to name
/// response topics by. This registry remembers the names per (client, broker-assigned session id).
///
/// Sessions are bound when created (full fetch response) and updated while alive. A session is
/// only tracked once it names such a topic, so other sessions cost nothing; one tracked from an
/// incremental fetch holds what was named from then on. A topic is forgotten once the session holds none of its partitions.
/// Sessions are dropped when the client closes them, when the broker reports them as unknown, when
/// the client disconnects, or after an idle TTL.
public final class FetchSessionRegistry {

    private static final long TTL_NANOS = TimeUnit.MINUTES.toNanos(5);
    private static final int MAX_SESSIONS = 4096;
    private static final long PRUNE_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(1);

    private static final class Entry {

        private final Map<String, String> physicalToVirtual = new HashMap<>();
        private final Map<TopicPartition, Long> fetchOffsets = new ConcurrentHashMap<>();
        private volatile long lastSeenNanos;

        private Entry(long nowNanos) {
            this.lastSeenNanos = nowNanos;
        }

        private void name(Map<String, String> renamed, Map<TopicPartition, Long> named) {
            renamed.forEach((physical, name) -> {
                // a virtual name already held wins over the topic's own
                if (physical.equals(name)) {
                    physicalToVirtual.putIfAbsent(physical, name);
                } else {
                    physicalToVirtual.put(physical, name);
                }
            });
            fetchOffsets.putAll(named);
        }

        private boolean holds(String topic) {
            for (TopicPartition partition : fetchOffsets.keySet()) {
                if (partition.topic().equals(topic)) {
                    return true;
                }
            }
            return false;
        }
    }

    /// A session's identity: the client connection (by identity) and the broker-assigned session id. Mutable only
    /// for [#LOOKUP]; a key stored in the map is never changed.
    private static final class Key {

        private Object client;
        private int sessionId;

        private Key(Object client, int sessionId) {
            this.client = client;
            this.sessionId = sessionId;
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof Key key && key.client == client && key.sessionId == sessionId;
        }

        @Override
        public int hashCode() {
            return 31 * System.identityHashCode(client) + sessionId;
        }
    }

    /// A reusable key per thread for [#virtualFor], which runs for every fetched topic and must not allocate.
    private static final ThreadLocal<Key> LOOKUP = ThreadLocal.withInitial(() -> new Key(null, 0));

    private final Map<Key, Entry> sessions = new ConcurrentHashMap<>();

    private volatile long prunedNanos = System.nanoTime() - PRUNE_INTERVAL_NANOS;

    /// Applies an incremental fetch request to its session: merges newly renamed topics, forgets
    /// those of the given physical topics the session holds no partition of and records activity. An
    /// unknown session starts being tracked here once a request names a topic to remember (non-empty
    /// `physicalToVirtual`). No-op for full fetches
    /// (session not yet created).
    public void onFetchRequest(Object client, int sessionId, Map<String, String> physicalToVirtual,
                               List<String> forgottenPhysical) {
        onFetchRequest(client, sessionId, physicalToVirtual, forgottenPhysical, Map.of(), List.of());
    }

    /// As [#onFetchRequest(Object, int, Map, List)], also remembering the partitions the request
    /// names, with their fetch offsets, and forgetting the partitions it forgets. A partition an
    /// incremental fetch leaves out stays in the session: the client only names a partition when its
    /// fetch offset changed.
    public void onFetchRequest(Object client, int sessionId, Map<String, String> physicalToVirtual, List<String> forgottenPhysical,
                               Map<TopicPartition, Long> fetchOffsets, List<TopicPartition> forgottenPartitions) {
        if (sessionId == 0) {
            return;
        }
        long now = System.nanoTime();
        maybePrune(now);
        var key = new Key(client, sessionId);
        Entry entry = sessions.get(key);
        if (entry == null) {
            if (physicalToVirtual.isEmpty()) {
                return;
            }
            entry = sessions.computeIfAbsent(key, k -> new Entry(now));
        }
        entry.lastSeenNanos = now;
        entry.name(physicalToVirtual, fetchOffsets);
        // after the named ones, in the order the broker applies a request
        forgottenPartitions.forEach(entry.fetchOffsets::remove);
        for (String topic : forgottenPhysical) {
            if (!entry.holds(topic)) {
                entry.physicalToVirtual.remove(topic);
            }
        }
    }

    /// Binds a freshly created session (full-fetch response) to the request's topic mapping.
    public void bindSession(
            Object client,
            int sessionId,
            Map<String, String> physicalToVirtual
    ) {
        bindSession(client, sessionId, physicalToVirtual, Map.of());
    }

    /// Binds a freshly created session to the request's topic mapping and the fetch offset of each
    /// partition it named.
    public void bindSession(
            Object client,
            int sessionId,
            Map<String, String> physicalToVirtual,
            Map<TopicPartition, Long> fetchOffsets
    ) {
        long now = System.nanoTime();
        maybePrune(now);
        if (sessionId == 0 || physicalToVirtual.isEmpty()) {
            return;
        }
        Entry entry = sessions.computeIfAbsent(new Key(client, sessionId), k -> new Entry(now));
        entry.name(physicalToVirtual, fetchOffsets);
    }

    /// The offset the client last fetched `partition` (physical topic) at on this session, if known.
    public OptionalLong fetchOffset(
            Object client,
            int sessionId,
            TopicPartition partition
    ) {
        Entry entry = sessions.get(new Key(client, sessionId));
        Long offset = entry == null ? null : entry.fetchOffsets.get(partition);
        return offset == null ? OptionalLong.empty() : OptionalLong.of(offset);
    }

    public boolean hasSession(
            Object client,
            int sessionId
    ) {
        return sessionId != 0 && sessions.containsKey(new Key(client, sessionId));
    }

    /// The name the client used for `physical` on this session, or `null` when the session does not
    /// hold it.
    public String virtualFor(
            Object client,
            int sessionId,
            String physical
    ) {
        long now = System.nanoTime();
        maybePrune(now);
        Key key = LOOKUP.get();
        key.client = client;
        key.sessionId = sessionId;
        Entry entry = sessions.get(key);
        key.client = null;
        if (entry == null) {
            return null;
        }
        entry.lastSeenNanos = now;
        return entry.physicalToVirtual.get(physical);
    }

    /// Drops one session (closed by the client or reported unknown by the broker).
    public void removeSession(
            Object client,
            int sessionId
    ) {
        sessions.remove(new Key(client, sessionId));
    }

    /// Drops every session belonging to a disconnected client.
    public void sessionClosed(Object client) {
        sessions.keySet().removeIf(key -> key.client == client);
    }

    private void maybePrune(long now) {
        if (sessions.size() < MAX_SESSIONS || now - prunedNanos < PRUNE_INTERVAL_NANOS) {
            return;
        }
        prunedNanos = now;
        sessions.entrySet().removeIf(entry -> now - entry.getValue().lastSeenNanos > TTL_NANOS);
    }
}
