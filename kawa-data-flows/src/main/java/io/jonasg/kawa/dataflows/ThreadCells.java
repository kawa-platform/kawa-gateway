package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.core.GatewayContext;
import org.jspecify.annotations.Nullable;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.WeakHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/// The cells of one thread. Only that thread looks up and adds; other threads read the published list from [#head].
final class ThreadCells {

    private static final String VIRTUAL_CLUSTER = "default";
    private static final String ANONYMOUS = "ANONYMOUS";
    private static final int MAX_CELLS = 50_000;
    private static final String DEFAULT_ID_PREFIX = "producer-";
    private static final VarHandle HEAD;

    static {
        try {
            HEAD = MethodHandles.lookup().findVarHandle(ThreadCells.class, "head", Cell.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    /// Weakly keyed by the connection, so a closed one is dropped without a disconnect hook.
    private final Map<Object, Connection> connections = new WeakHashMap<>();
    private final Map<Client, Map<String, Cell>> writes = new HashMap<>();
    /// Reads are kept per connection identity rather than per [Client], since each may belong to another group.
    private final Map<Connection, Map<String, Cell>> reads = new HashMap<>();
    private @Nullable Cell head;
    /// The number of live cells of all threads that share it.
    private final AtomicInteger size;
    private volatile boolean evictions;

    ThreadCells() {
        this(new AtomicInteger());
    }

    ThreadCells(AtomicInteger size) {
        this.size = size;
    }

    /// The identity of the connection `context` belongs to.
    Connection connection(GatewayContext context, @Nullable String clientId) {
        String principal = context.principal() == null ? ANONYMOUS : context.principal();
        Connection connection = connections.get(context.source());
        if (connection == null
                || !principal.equals(connection.client().principal())
                || !Objects.equals(clientId, connection.clientId())
                || !Objects.equals(context.clientHost(), connection.host())) {
            var client = new Client(VIRTUAL_CLUSTER, principal, ClientIdNormalizer.normalize(clientId));
            connection = new Connection(client, clientId, context.clientHost());
            connections.put(context.source(), connection);
        }
        return connection;
    }

    /// The identity of a connection known to produce in `transactionalId`. A `client.id` of `producer-` followed by
    /// that id is the client library's default.
    Connection producer(GatewayContext context, Connection connection, String transactionalId) {
        Client client = connection.client();
        String clientId = connection.clientId();
        if (client.defaultClientId() != null || !isDefaultId(clientId, transactionalId)) {
            return connection;
        }
        var producer = new Connection(new Client(client.virtualCluster(), client.principal(), null, clientId), clientId, connection.host());
        connections.put(context.source(), producer);
        return producer;
    }

    private static boolean isDefaultId(@Nullable String clientId, String transactionalId) {
        return clientId != null
                && clientId.length() == DEFAULT_ID_PREFIX.length() + transactionalId.length()
                && clientId.startsWith(DEFAULT_ID_PREFIX)
                && clientId.endsWith(transactionalId);
    }

    /// The cell of an edge, published to readers when it is new, or `null` when it is new and there is no room.
    @Nullable Cell cell(FlowEdgeKind kind, Connection connection, String topic, String physicalTopic) {
        var byTopic = kind == FlowEdgeKind.WRITES ? writes.get(connection.client()) : reads.get(connection);
        Cell cell = byTopic == null ? null : byTopic.get(topic);
        return cell != null && !cell.evicted() ? cell : publish(kind, connection, topic, physicalTopic);
    }

    private @Nullable Cell publish(FlowEdgeKind kind, Connection connection, String topic, String physicalTopic) {
        if (evictions) {
            purge();
        }
        if (size.get() >= MAX_CELLS) {
            return null;
        }
        // threads racing for the last places may overshoot by one each, which is harmless
        size.incrementAndGet();
        var cell = new Cell(connection, kind, topic, physicalTopic, head);
        var byTopic = kind == FlowEdgeKind.WRITES ? byTopic(writes, connection.client()) : byTopic(reads, connection);
        byTopic.put(topic, cell);
        HEAD.setRelease(this, cell);
        return cell;
    }

    /// Tells the thread that some of its cells were evicted.
    void evicted() {
        evictions = true;
        size.decrementAndGet();
    }

    /// Unlinks the evicted cells. A reader standing on one still finds the rest of the list behind it.
    private void purge() {
        evictions = false;
        Cell previous = null;
        for (Cell cell = head; cell != null; cell = cell.next) {
            if (!cell.evicted()) {
                previous = cell;
            } else if (previous == null) {
                HEAD.setRelease(this, cell.next);
            } else {
                previous.next = cell.next;
            }
        }
        purge(writes);
        purge(reads);
    }

    private static <K> void purge(Map<K, Map<String, Cell>> cells) {
        cells.values().forEach(byTopic -> byTopic.values().removeIf(Cell::evicted));
        cells.values().removeIf(Map::isEmpty);
    }

    private static <K> Map<String, Cell> byTopic(Map<K, Map<String, Cell>> cells, K key) {
        var byTopic = cells.get(key);
        if (byTopic == null) {
            byTopic = new HashMap<>();
            cells.put(key, byTopic);
        }
        return byTopic;
    }

    @Nullable Cell head() {
        return (Cell) HEAD.getAcquire(this);
    }
}
