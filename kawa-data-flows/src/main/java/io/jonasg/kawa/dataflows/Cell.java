package io.jonasg.kawa.dataflows;

import org.jspecify.annotations.Nullable;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

/// What one thread has seen of one edge. Only that thread writes them, with plain (opaque) writes; any thread
/// may read them.
final class Cell {

    private static final VarHandle LAST_SEEN;
    private static final VarHandle PHYSICAL_TOPIC;
    private static final VarHandle EVICTED;

    static {
        try {
            var lookup = MethodHandles.lookup();
            LAST_SEEN = lookup.findVarHandle(Cell.class, "lastSeen", long.class);
            PHYSICAL_TOPIC = lookup.findVarHandle(Cell.class, "physicalTopic", String.class);
            EVICTED = lookup.findVarHandle(Cell.class, "evicted", boolean.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    /// The raw `client.id`s an edge keeps.
    private static final int MAX_CLIENT_IDS = 10;

    /// The connection the cell was made for. All reads of a cell come from the same client ([ClientGroups]).
    final Connection connection;
    final FlowEdgeKind kind;
    final String topic;
    /// The cell its thread published before this one. Only that thread changes it, to unlink evicted cells.
    volatile @Nullable Cell next;
    final Distinct clientIds = new Distinct(MAX_CLIENT_IDS);
    final Distinct hosts = new Distinct(Integer.MAX_VALUE);

    private String physicalTopic;
    private long lastSeen;
    private boolean evicted;

    Cell(Connection connection, FlowEdgeKind kind, String topic, String physicalTopic, @Nullable Cell next) {
        this.connection = connection;
        this.kind = kind;
        this.topic = topic;
        this.physicalTopic = physicalTopic;
        this.next = next;
    }

    void touch(Connection connection, String physical, long now) {
        if (!physical.equals(physicalTopic)) {
            PHYSICAL_TOPIC.setRelease(this, physical);
        }
        LAST_SEEN.setOpaque(this, now);
        clientIds.add(connection.clientId());
        hosts.add(connection.host());
    }

    /// Marks the cell as no longer held; its thread unlinks it later.
    void evict() {
        EVICTED.setOpaque(this, true);
    }

    boolean evicted() {
        return (boolean) EVICTED.getOpaque(this);
    }

    String physicalTopic() {
        return (String) PHYSICAL_TOPIC.getAcquire(this);
    }

    long lastSeen() {
        return (long) LAST_SEEN.getOpaque(this);
    }
}
