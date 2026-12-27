package io.jonasg.kawa.dataflows;

import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/// The consumer groups of each client, shared by all threads: a client's group requests may go through another
/// connection, and thread, than its fetches. A client is its principal, raw `client.id` and host ([Connection]).
///
/// It holds a bounded number of clients and forgets those idle for longer than the retention. Only group requests
/// and snapshots use it, never a fetch.
final class ClientGroups {

    private static final int MAX_CLIENTS = 50_000;
    private static final int MAX_GROUPS_PER_CLIENT = 100;
    private static final long FULL_EVICTION_INTERVAL_MILLIS = 1_000;

    private final CoarseClock clock;
    private final Supplier<Duration> retention;
    private final Map<Connection, Memberships> clients = new ConcurrentHashMap<>();
    private volatile long evictedWhenFull = Long.MIN_VALUE / 2;

    ClientGroups(CoarseClock clock, Supplier<Duration> retention) {
        this.clock = clock;
        this.retention = retention;
    }

    void attach(GroupUpdate update) {
        long now = clock.millis();
        if (clients.size() >= MAX_CLIENTS && !clients.containsKey(update.client())) {
            if (now - evictedWhenFull >= FULL_EVICTION_INTERVAL_MILLIS) {
                evictedWhenFull = now;
                evictIdle();
            }
            if (clients.size() >= MAX_CLIENTS) {
                return;
            }
        }
        clients.compute(update.client(), (_, known) -> {
            var memberships = known == null ? new Memberships() : known;
            memberships.attach(update, now);
            return memberships;
        });
    }

    /// The group a fetch of `topic` by `client` belongs to, or `null` when none is known. The fetch happened at
    /// `fetchedAt`, which keeps the client from being forgotten.
    @Nullable String groupOf(Connection client, String topic, long fetchedAt) {
        var memberships = clients.get(client);
        return memberships == null ? null : memberships.groupOf(topic, fetchedAt);
    }

    void evictIdle() {
        long now = clock.millis();
        Duration kept = retention.get();
        clients.values().removeIf(memberships -> Duration.ofMillis(now - memberships.lastSeen()).compareTo(kept) > 0);
    }

    private static final class Memberships {

        /// In the order the groups were first seen.
        private final Map<String, Group> groups = new LinkedHashMap<>();
        private long lastSeen;

        synchronized void attach(GroupUpdate update, long now) {
            lastSeen = Math.max(lastSeen, now);
            var group = groups.computeIfAbsent(update.group(), _ -> new Group());
            group.committed.addAll(update.committed());
            if (update.subscribed() != null) {
                group.subscribed = update.subscribed();
            }
            if (update.regex() != null) {
                group.regex = update.regex();
            }
            if (groups.size() > MAX_GROUPS_PER_CLIENT) {
                groups.remove(groups.keySet().iterator().next());
            }
        }

        /// The only group of the client; of several, the newest that has the topic, else the newest that subscribes by
        /// regular expression.
        synchronized @Nullable String groupOf(String topic, long fetchedAt) {
            lastSeen = Math.max(lastSeen, fetchedAt);
            String only = null;
            String matching = null;
            String regex = null;
            for (var entry : groups.entrySet()) {
                only = entry.getKey();
                Group group = entry.getValue();
                if (group.committed.contains(topic) || group.subscribed.contains(topic)) {
                    matching = entry.getKey();
                } else if (group.regex) {
                    regex = entry.getKey();
                }
            }
            if (groups.size() == 1) {
                return only;
            }
            return matching != null ? matching : regex;
        }

        synchronized long lastSeen() {
            return lastSeen;
        }
    }

    private static final class Group {

        private final Set<String> committed = new HashSet<>();
        private Set<String> subscribed = Set.of();
        private boolean regex;
    }
}
