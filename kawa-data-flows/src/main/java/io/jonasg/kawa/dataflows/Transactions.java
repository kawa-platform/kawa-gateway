package io.jonasg.kawa.dataflows;

import io.micrometer.core.instrument.Counter;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/// Follows the transactions of producers to know which topics end up in which: the topics whose offsets a committed
/// transaction holds, paired with the topics written in it. Shared by all threads, since the requests of one
/// transaction go through several connections; every entry is only touched inside the atomic methods of its map.
///
/// A producer that sets no `client.id` of its own gets one derived from its `transactional.id`; it is named after the
/// consumer group it commits offsets for, which is remembered here too.
final class Transactions {

    private static final int MAX_OPEN = 50_000;
    private static final int MAX_LINEAGE = 50_000;
    private static final int MAX_GROUPS = 50_000;
    private static final int MAX_CLIENT_IDS = 10;
    /// How long an open transaction may be idle before it is forgotten, well past Kafka's transaction timeout.
    private static final long IDLE_MILLIS = Duration.ofHours(1).toMillis();

    private final CoarseClock clock;
    private final Counter dropped;
    private final Map<Id, Open> open = new ConcurrentHashMap<>();
    private final Map<LineageKey, Lineage> lineage = new ConcurrentHashMap<>();
    private final Map<Client, Group> groups = new ConcurrentHashMap<>();

    Transactions(CoarseClock clock, Counter dropped) {
        this.clock = clock;
        this.dropped = dropped;
    }

    void wrote(String principal, String transactionalId, String topic) {
        update(new Id(principal, transactionalId), transaction -> transaction.written.add(topic));
    }

    /// Records offsets the broker accepted, by the client's topic name and the topic behind it.
    void consumed(String principal, String transactionalId, Map<String, String> physicalTopics) {
        update(new Id(principal, transactionalId), transaction -> transaction.consumed.putAll(physicalTopics));
    }

    /// Remembers the group of a producer without a `client.id` of its own.
    void committedAs(Client producer, String group) {
        if (groups.size() < MAX_GROUPS || groups.containsKey(producer)) {
            groups.put(producer, new Group(group, clock.millis()));
        }
    }

    /// Who `client` counts as: a producer without a `client.id` of its own is named after its group, if known.
    Client named(Client client) {
        if (client.defaultClientId() == null) {
            return client;
        }
        Group group = groups.get(client);
        return new Client(client.virtualCluster(), client.principal(), group == null ? null : group.name());
    }

    /// Forgets the open transaction, without lineage.
    void drop(String principal, String transactionalId) {
        open.remove(new Id(principal, transactionalId));
    }

    /// Forgets the transaction and, when it committed, records its lineage.
    void end(Connection producer, String transactionalId, boolean committed) {
        Open transaction = open.remove(new Id(producer.client().principal(), transactionalId));
        if (transaction == null || !committed) {
            return;
        }
        long now = clock.millis();
        transaction.consumed.forEach((from, physical) -> {
            for (String to : transaction.written) {
                if (!from.equals(to)) {
                    link(new LineageKey(producer.client(), from, to), producer, physical, now);
                }
            }
        });
    }

    /// Passes every lineage seen within `kept` to `action`, forgetting older ones and idle open transactions.
    void forEachLineage(long now, long kept, BiConsumer<LineageKey, Lineage> action) {
        open.keySet().forEach(id -> open.computeIfPresent(id, (_, transaction) ->
                now - transaction.lastSeen > IDLE_MILLIS ? null : transaction));
        groups.values().removeIf(group -> now - group.lastSeen() > kept);
        lineage.keySet().forEach(key -> lineage.computeIfPresent(key, (_, seen) -> {
            if (now - seen.lastSeen > kept) {
                return null;
            }
            action.accept(key, seen);
            return seen;
        }));
    }

    private void update(Id id, Consumer<Open> change) {
        if (open.size() >= MAX_OPEN && !open.containsKey(id)) {
            return;
        }
        open.compute(id, (_, existing) -> {
            Open transaction = existing == null ? new Open() : existing;
            change.accept(transaction);
            transaction.lastSeen = clock.millis();
            return transaction;
        });
    }

    private void link(LineageKey key, Connection producer, String physicalTopic, long now) {
        if (lineage.size() >= MAX_LINEAGE && !lineage.containsKey(key)) {
            dropped.increment();
            return;
        }
        lineage.compute(key, (_, existing) -> {
            Lineage seen = existing == null ? new Lineage() : existing;
            seen.physicalTopic = physicalTopic;
            seen.lastSeen = now;
            add(seen.clientIds, producer.clientId(), MAX_CLIENT_IDS);
            add(seen.hosts, producer.host(), Integer.MAX_VALUE);
            return seen;
        });
    }

    private static void add(Set<String> values, @Nullable String value, int limit) {
        if (value != null && values.size() < limit) {
            values.add(value);
        }
    }

    /// What identifies a transaction across the connections of its producer.
    private record Id(String principal, String transactionalId) {
    }

    private record Group(String name, long lastSeen) {
    }

    record LineageKey(Client producer, String from, String to) {
    }

    static final class Lineage {

        private final Set<String> clientIds = new HashSet<>();
        private final Set<String> hosts = new HashSet<>();
        private String physicalTopic = "";
        private long lastSeen;

        Set<String> clientIds() {
            return Collections.unmodifiableSet(clientIds);
        }

        Set<String> hosts() {
            return Collections.unmodifiableSet(hosts);
        }

        String physicalTopic() {
            return physicalTopic;
        }

        long lastSeen() {
            return lastSeen;
        }
    }

    private static final class Open {

        private final Set<String> written = new HashSet<>();
        /// The topics whose offsets were committed, by the client's name, with the topic behind each.
        private final Map<String, String> consumed = new HashMap<>();
        private long lastSeen;
    }
}
