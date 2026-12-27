package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.dataflows.FlowRecords.EdgeId;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;

/// A [FlowGraphStore] with a clock and a retention the test moves.
final class FlowGraphStoreHarness {

    static final Instant NOW = Instant.parse("2026-12-15T12:00:00Z");

    private Instant now = NOW;
    Duration retention = Duration.ofDays(30);

    final FlowGraphStore store = new FlowGraphStore(new Clock() {
        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }, () -> retention);

    void advance(Duration duration) {
        now = now.plus(duration);
    }

    static Instant ago(Duration duration) {
        return NOW.minus(duration);
    }

    /// An edge on a physical topic, last seen a minute ago.
    void edge(EdgeId id) {
        edge(id, Duration.ofMinutes(1));
    }

    void edge(EdgeId id, Duration lastSeenAgo) {
        edge(id, ago(lastSeenAgo), ago(lastSeenAgo), id.topic());
    }

    void edge(EdgeId id, Instant firstSeen, Instant lastSeen, String physical) {
        var basis = id.kind().equals("lineage") ? "transaction" : null;
        store.accept(FlowRecords.edgeKey(id), FlowRecords.edgeValue(firstSeen, lastSeen, physical, basis, List.of(), 1));
    }

    /// An edge on a physical topic, last seen a minute ago, counted from clients with these `client.id`s.
    void edgeBy(EdgeId id, String... clientIds) {
        var basis = id.kind().equals("lineage") ? "transaction" : null;
        var seen = ago(Duration.ofMinutes(1));
        store.accept(FlowRecords.edgeKey(id), FlowRecords.edgeValue(seen, seen, id.topic(), basis, List.of(clientIds), 1));
    }

    FlowGraph graph() {
        return store.flows(Window.H24, null).graph();
    }
}
