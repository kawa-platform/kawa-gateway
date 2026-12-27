package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.dataflows.FlowRecords.EdgeId;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.IntStream;

import static io.jonasg.kawa.dataflows.FlowGraphStoreHarness.NOW;
import static io.jonasg.kawa.dataflows.FlowGraphStoreHarness.ago;
import static io.jonasg.kawa.test.KawaAssertions.assertThat;

/// What a gateway instance writes to the flows topic, given what it counted and what the topic holds.
class FlowFlusherTest {

    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final Duration INTERVAL = Duration.ofSeconds(30);
    private static final EdgeId WRITES = EdgeId.writes("checkout", "checkout-svc", "orders");

    private final FlowGraphStoreHarness flows = new FlowGraphStoreHarness();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final FlowFlusher flusher = new FlowFlusher(flows.store, registry);

    @BeforeEach
    void readTheTopicToItsEnd() {
        flows.store.markCaughtUp();
    }

    @Test
    void writesANewEdge() {
        // when
        var records = flusher.flush(List.of(writes(ago(Duration.ofMinutes(1)))));

        // then
        var edge = only(records);
        assertThat(edge.key()).isEqualTo(FlowRecords.edgeKey(WRITES));
        assertThat(JSON.readTree(edge.value())).isEqualTo(JSON.readTree("""
                {"firstSeen":"2026-12-15T11:59:00Z","lastSeen":"2026-12-15T11:59:00Z","physical":"orders",
                 "clientIds":["checkout-svc-1"],"hosts":2,"v":1}"""));
    }

    @Test
    void writesNothingBeforeTheTopicWasReadToItsEnd() {
        // given
        flows.store.clear();
        flows.edge(WRITES, Duration.ofDays(31));

        // when
        var records = flusher.flush(List.of(writes(ago(Duration.ofMinutes(1)))));

        // then
        assertThat(records).withFailMessage(() -> "Records were written before catching up: " + records).isEmpty();
    }

    @Test
    void writesAReadOfAVirtualTopicWithItsGroupAndPhysicalTopic() {
        // given
        var read = new FlowEdge(FlowEdgeKind.READS, "default", "analytics", "analytics-svc", "eu.orders", null, "analytics",
                "orders", ago(Duration.ofMinutes(1)), Set.of("analytics-svc"), 1);

        // when
        var records = flusher.flush(List.of(read));

        // then
        var edge = only(records);
        assertThat(edge.key()).isEqualTo(FlowRecords.edgeKey(EdgeId.reads("analytics", "analytics-svc", "eu.orders", "analytics")));
        assertThat(JSON.readTree(edge.value()).get("physical").stringValue()).isEqualTo("orders");
    }

    @Test
    void keepsAtMostTenClientIds() {
        // given
        var clientIds = new LinkedHashSet<String>();
        IntStream.range(0, 12).forEach(i -> clientIds.add("checkout-svc-" + i));
        var edge = new FlowEdge(FlowEdgeKind.WRITES, "default", "checkout", "checkout-svc", "orders", null, null, "orders",
                ago(Duration.ofMinutes(1)), clientIds, 12);

        // when
        var records = flusher.flush(List.of(edge));

        // then
        assertThat(JSON.readTree(only(records).value()).get("clientIds").size()).isEqualTo(10);
    }

    @Test
    void leavesAStoredEdgeUntilItWasSeenFiveMinutesLater() {
        // given
        var stored = ago(Duration.ofMinutes(10));
        flows.edge(WRITES, stored, stored, "orders");

        // when
        var records = flusher.flush(List.of(writes(stored.plus(Duration.ofMinutes(5).minusSeconds(1)))));

        // then
        assertThat(records).isEmpty();
    }

    @Test
    void rewritesAStoredEdgeSeenFiveMinutesLaterAndKeepsItsFirstSighting() {
        // given
        var firstSeen = ago(Duration.ofDays(20));
        var stored = ago(Duration.ofMinutes(10));
        flows.edge(WRITES, firstSeen, stored, "orders");
        var seen = stored.plus(Duration.ofMinutes(5));

        // when
        var records = flusher.flush(List.of(writes(seen)));

        // then
        var value = JSON.readTree(only(records).value());
        assertThat(value.get("firstSeen").stringValue()).isEqualTo(firstSeen.toString());
        assertThat(value.get("lastSeen").stringValue()).isEqualTo(seen.toString());
    }

    @Test
    void leavesAnEdgeAnotherInstanceSawLater() {
        // given
        flows.edge(WRITES, Duration.ofMinutes(1));

        // when
        var records = flusher.flush(List.of(writes(ago(Duration.ofMinutes(20)))));

        // then
        assertThat(records).isEmpty();
    }

    @Test
    void tombstonesAStoredEdgePastRetention() {
        // given
        flows.edge(WRITES, flows.retention.plusSeconds(1));

        // when
        var records = flusher.flush(List.of());

        // then
        assertThat(records).containsExactly(new FlowRecord(FlowRecords.edgeKey(WRITES), null));
    }

    @Test
    void keepsAStoredEdgeWithinRetention() {
        // given
        flows.edge(WRITES, flows.retention.minusSeconds(1));

        // when
        var records = flusher.flush(List.of());

        // then
        assertThat(records).isEmpty();
    }

    @Test
    void doesNotBringBackAnEdgePastRetention() {
        // when
        var records = flusher.flush(List.of(writes(NOW.minus(flows.retention).minusSeconds(1))));

        // then
        assertThat(records).filteredOn(record -> record.value() != null).isEmpty();
    }

    @Test
    void rewritesRatherThanTombstonesAnExpiredEdgeItJustSaw() {
        // given
        flows.edge(WRITES, flows.retention.plusDays(1));

        // when
        var records = flusher.flush(List.of(writes(ago(Duration.ofSeconds(1)))));

        // then
        assertThat(only(records).value()).isNotNull();
    }

    @Test
    void writesAgainWhatNeverReachedTheTopicWithItsFirstSighting() {
        // given
        var firstSeen = ago(Duration.ofMinutes(1));
        flusher.flush(List.of(writes(firstSeen)));
        flusher.failed(new IllegalStateException("broker unreachable"));
        flows.advance(INTERVAL);

        // when
        var records = flusher.flush(List.of(writes(NOW)));

        // then
        var value = JSON.readTree(only(records).value());
        assertThat(value.get("firstSeen").stringValue()).isEqualTo(firstSeen.toString());
        assertThat(value.get("lastSeen").stringValue()).isEqualTo(NOW.toString());
    }

    @Test
    void writesOnlyEdgeRecords() {
        // when
        var records = flusher.flush(List.of(writes(NOW), lineage("orders", "invoices", NOW)));

        // then
        assertThat(records).hasSize(2).allSatisfy(record ->
                assertThat(JSON.readTree(record.key()).get("t").stringValue()).isEqualTo("edge"));
    }

    @Test
    void leavesALegacyRateRecordAlone() {
        // given
        flows.store.accept(FlowRecords.legacyRateKey("gateway-gone", WRITES),
                "{\"recordsPerSec\":1,\"bytesPerSec\":100,\"at\":\"2026-12-15T09:00:00Z\"}");

        // when
        var records = flusher.flush(List.of());

        // then
        assertThat(records).isEmpty();
    }

    @Test
    void countsAFailedFlush() {
        // when
        flusher.failed(new IllegalStateException("topic not writable"));

        // then
        assertThat(registry.get("kawa.flows.flush.errors").counter().count()).isEqualTo(1);
    }

    @Test
    void writesALineageEdgeWithItsTargetAndBasis() {
        // when
        var records = flusher.flush(List.of(lineage("orders", "invoices", ago(Duration.ofMinutes(1)))));

        // then
        var edge = only(records);
        assertThat(edge.key()).isEqualTo(FlowRecords.edgeKey(EdgeId.lineage("billing", "billing", "orders", "invoices")));
        assertThat(JSON.readTree(edge.value())).isEqualTo(JSON.readTree("""
                {"firstSeen":"2026-12-15T11:59:00Z","lastSeen":"2026-12-15T11:59:00Z","physical":"orders",
                 "basis":"transaction","clientIds":["billing"],"hosts":1,"v":1}"""));
    }

    @Test
    void writesALineageEdgeForEachTargetOfATopic() {
        // when
        var records = flusher.flush(List.of(
                lineage("orders", "invoices", ago(Duration.ofMinutes(1))),
                lineage("orders", "audit", ago(Duration.ofMinutes(1)))));

        // then
        assertThat(records).extracting(FlowRecord::key).containsExactlyInAnyOrder(
                FlowRecords.edgeKey(EdgeId.lineage("billing", "billing", "orders", "invoices")),
                FlowRecords.edgeKey(EdgeId.lineage("billing", "billing", "orders", "audit")));
    }

    @Test
    void leavesAStoredLineageEdgeUntilItWasSeenFiveMinutesLater() {
        // given
        publish(flusher.flush(List.of(lineage("orders", "invoices", ago(Duration.ofMinutes(10))))));

        // when
        var tooSoon = flusher.flush(List.of(lineage("orders", "invoices", ago(Duration.ofMinutes(6)))));
        var later = flusher.flush(List.of(lineage("orders", "invoices", ago(Duration.ofMinutes(5)))));

        // then
        assertThat(tooSoon).isEmpty();
        assertThat(JSON.readTree(only(later).value()).get("firstSeen").stringValue())
                .isEqualTo(ago(Duration.ofMinutes(10)).toString());
    }

    @Test
    void showsAWrittenLineageEdgeInTheGraph() {
        // when
        publish(flusher.flush(List.of(lineage("orders", "invoices", ago(Duration.ofMinutes(1))))));

        // then
        assertThat(flows.graph().edges()).singleElement().satisfies(edge -> {
            assertThat(edge.kind()).isEqualTo(FlowEdgeKind.LINEAGE);
            assertThat(edge.from()).isEqualTo("topic:default:orders");
            assertThat(edge.to()).isEqualTo("topic:default:invoices");
            assertThat(edge.basis()).isEqualTo(LineageBasis.TRANSACTION);
            assertThat(edge.via()).isEqualTo("app:default:billing:billing");
        });
    }

    private static FlowEdge lineage(String from, String to, Instant lastSeen) {
        return new FlowEdge(FlowEdgeKind.LINEAGE, "default", "billing", "billing", from, to, null, from,
                lastSeen, Set.of("billing"), 1);
    }

    /// The writer of `checkout-svc`.
    private static FlowEdge writes(Instant lastSeen) {
        return new FlowEdge(FlowEdgeKind.WRITES, "default", "checkout", "checkout-svc", "orders", null, null, "orders",
                lastSeen, Set.of("checkout-svc-1"), 2);
    }

    /// What the topic reader does with the records once they are written.
    private void publish(List<FlowRecord> records) {
        records.forEach(record -> flows.store.accept(record.key(), record.value()));
    }

    private static FlowRecord only(List<FlowRecord> records) {
        assertThat(records).withFailMessage(() -> "Not exactly one record was written: " + Arrays.toString(records.toArray())).hasSize(1);
        return records.getFirst();
    }
}
