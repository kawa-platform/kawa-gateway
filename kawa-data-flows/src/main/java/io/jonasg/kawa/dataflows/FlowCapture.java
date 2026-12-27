package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.config.DataFlowsConfig;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/// Holds the flows seen, one set of cells per thread, so that capturing takes no lock and no compare-and-swap:
/// each thread writes only its own cells, and [#snapshot] merges them.
public final class FlowCapture {

    private static final Logger log = LoggerFactory.getLogger(FlowCapture.class);

    private final CoarseClock clock;
    private final Counter errors;
    private final Counter dropped;
    private final AtomicInteger edgeCount;
    private final Supplier<Duration> retention;
    /// Shared by the threads, to bound the cells of all of them together.
    private final AtomicInteger size = new AtomicInteger();
    private final Queue<ThreadCells> threads = new ConcurrentLinkedQueue<>();
    private final ThreadLocal<ThreadCells> cells = ThreadLocal.withInitial(() -> {
        var created = new ThreadCells(size);
        threads.add(created);
        return created;
    });

    private final ClientGroups groups;
    private final Transactions transactions;

    public FlowCapture(CoarseClock clock, MeterRegistry registry) {
        this(clock, registry, () -> new DataFlowsConfig(null).retentionDuration());
    }

    /// @param retention how long an idle edge and the groups of an idle client are remembered
    public FlowCapture(CoarseClock clock, MeterRegistry registry, Supplier<Duration> retention) {
        this.clock = clock;
        this.groups = new ClientGroups(clock, retention);
        this.retention = retention;
        this.errors = registry.counter("kawa.flows.capture.errors");
        this.dropped = registry.counter("kawa.flows.dropped");
        this.edgeCount = registry.gauge("kawa.flows.edges", new AtomicInteger());
        this.transactions = new Transactions(clock, dropped);
    }

    /// Every edge seen so far, merged over all threads, without what has been idle past retention, which is
    /// forgotten. Safe to call while traffic is being captured.
    public synchronized List<FlowEdge> snapshot() {
        Map<EdgeId, Totals> edges = new LinkedHashMap<>();
        long now = clock.millis();
        long kept = retention.get().toMillis();
        for (ThreadCells thread : threads) {
            for (Cell cell = thread.head(); cell != null; cell = cell.next) {
                long lastSeen = cell.lastSeen();
                // a cell just published has seen nothing yet
                if (cell.evicted() || lastSeen == 0) {
                    continue;
                }
                if (now - lastSeen > kept) {
                    cell.evict();
                    thread.evicted();
                    continue;
                }
                edges.computeIfAbsent(edgeId(cell), _ -> new Totals()).add(cell);
            }
        }
        groups.evictIdle();
        transactions.forEachLineage(now, kept, (key, lineage) -> edges
                .computeIfAbsent(new EdgeId(FlowEdgeKind.LINEAGE, transactions.named(key.producer()), key.from(), null, key.to()),
                        _ -> new Totals())
                .add(lineage));
        List<FlowEdge> snapshot = new ArrayList<>(edges.size());
        edges.forEach((id, totals) -> snapshot.add(new FlowEdge(id.kind(), id.client().virtualCluster(), id.client().principal(),
                id.client().application(), id.topic(), id.to(), id.group(), totals.physicalTopic,
                Instant.ofEpochMilli(totals.lastSeen), Set.copyOf(totals.clientIds), totals.hosts.size())));
        edgeCount.set(snapshot.size());
        return snapshot;
    }

    /// The edge a cell belongs to. The group of a read is the one known now, so that reads seen before the
    /// group was known are its own too; it also names an application that has no name of its own.
    private EdgeId edgeId(Cell cell) {
        Client client = transactions.named(cell.connection.client());
        String group = cell.kind == FlowEdgeKind.READS ? groups.groupOf(cell.connection, cell.topic, cell.lastSeen()) : null;
        if (group != null && client.application() == null) {
            client = new Client(client.virtualCluster(), client.principal(), group);
        }
        return new EdgeId(cell.kind, client, cell.topic, group, null);
    }

    ClientGroups groups() {
        return groups;
    }

    Transactions transactions() {
        return transactions;
    }

    /// The calling thread's cells.
    ThreadCells cells() {
        return cells.get();
    }

    void touch(Connection connection, FlowEdgeKind kind, String topic, String physicalTopic) {
        Cell cell = cells().cell(kind, connection, topic, physicalTopic);
        if (cell == null) {
            dropped.increment();
            return;
        }
        cell.touch(connection, physicalTopic, clock.millis());
    }

    void failed(RuntimeException e) {
        errors.increment();
        log.debug("Could not capture a request", e);
    }

    private record EdgeId(FlowEdgeKind kind, Client client, String topic, @Nullable String group, @Nullable String to) {
    }

    private static final class Totals {

        private final Set<String> clientIds = new HashSet<>();
        private final Set<String> hosts = new HashSet<>();
        private @Nullable String physicalTopic;
        private long lastSeen = Long.MIN_VALUE;

        private void add(Cell cell) {
            // the physical topic of the latest traffic: a virtual topic may have been repointed
            if (cell.lastSeen() > lastSeen) {
                lastSeen = cell.lastSeen();
                physicalTopic = cell.physicalTopic();
            }
            cell.clientIds.addTo(clientIds);
            cell.hosts.addTo(hosts);
        }

        private void add(Transactions.Lineage lineage) {
            if (lineage.lastSeen() > lastSeen) {
                lastSeen = lineage.lastSeen();
                physicalTopic = lineage.physicalTopic();
            }
            clientIds.addAll(lineage.clientIds());
            hosts.addAll(lineage.hosts());
        }
    }
}
