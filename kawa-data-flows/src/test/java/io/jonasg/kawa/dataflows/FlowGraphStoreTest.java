package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.dataflows.FlowRecords.EdgeId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;

import static io.jonasg.kawa.dataflows.FlowGraphStoreHarness.ago;
import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.tuple;

class FlowGraphStoreTest {

    private static final EdgeId WRITES = EdgeId.writes("checkout", "checkout-svc", "orders");
    private static final EdgeId READS = EdgeId.reads("analytics", "analytics-svc", "orders", "analytics");

    private final FlowGraphStoreHarness flows = new FlowGraphStoreHarness();

    @Test
    void showsAWriteFromTheApplicationToTheTopic() {
        // when
        flows.edge(WRITES, ago(Duration.ofDays(2)), ago(Duration.ofMinutes(3)), "orders");

        // then
        assertThat(flows.graph().edges()).containsExactly(new FlowGraphEdge("app:default:checkout:checkout-svc", "topic:default:orders",
                FlowEdgeKind.WRITES, ago(Duration.ofDays(2)), ago(Duration.ofMinutes(3)), null, null, null));
    }

    @Test
    void showsAReadFromTheTopicToTheApplicationWithItsGroup() {
        // when
        flows.edge(READS);

        // then
        assertThat(flows.graph().edges())
                .extracting(FlowGraphEdge::from, FlowGraphEdge::to, FlowGraphEdge::kind, FlowGraphEdge::group)
                .containsExactly(tuple("topic:default:orders", "app:default:analytics:analytics-svc", FlowEdgeKind.READS, "analytics"));
    }

    @Test
    void showsOneReadPerGroupOfAnApplication() {
        // when
        flows.edge(READS);
        flows.edge(EdgeId.reads("analytics", "analytics-svc", "orders", "replay"));

        // then
        assertThat(flows.graph().edges()).extracting(FlowGraphEdge::group).containsExactlyInAnyOrder("analytics", "replay");
    }

    @Test
    void showsTheLatestValueOfAnEdge() {
        // given
        flows.edge(WRITES, Duration.ofHours(3));

        // when
        flows.edge(WRITES, Duration.ofMinutes(1));

        // then
        assertThat(flows.graph().edges()).extracting(FlowGraphEdge::lastSeen).containsExactly(ago(Duration.ofMinutes(1)));
    }

    @Test
    void removesAnEdgeAndItsNodesOnATombstone() {
        // given
        flows.edge(WRITES);

        // when
        flows.store.accept(FlowRecords.edgeKey(WRITES), null);

        // then
        assertThat(flows.graph().edges()).isEmpty();
        assertThat(flows.graph().nodes()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({"M15, PT14M, PT16M", "H1, PT59M, PT61M", "H24, PT23H, PT25H", "D7, P6D, P8D", "D30, P29D, P31D"})
    void showsOnlyEdgesLastSeenWithinTheWindow(Window window, Duration inside, Duration outside) {
        // given
        flows.retention = Duration.ofDays(60);
        flows.edge(WRITES, inside);
        flows.edge(READS, outside);

        // when
        var graph = flows.store.flows(window, null).graph();

        // then
        assertThat(graph.edges()).extracting(FlowGraphEdge::kind).containsExactly(FlowEdgeKind.WRITES);
        assertThat(graph.nodes()).extracting(FlowNode::id).containsExactlyInAnyOrder("app:default:checkout:checkout-svc", "topic:default:orders");
    }

    @Test
    void leavesOutEdgesPastTheRetention() {
        // given
        flows.edge(WRITES, Duration.ofHours(2));
        flows.edge(READS, Duration.ofMinutes(5));

        // when
        flows.retention = Duration.ofHours(1);

        // then
        assertThat(flows.graph().edges()).extracting(FlowGraphEdge::kind).containsExactly(FlowEdgeKind.READS);
    }

    @Test
    void dropsNewEdgesBeyond50000AndWarns() {
        // given
        for (int i = 0; i < 50_000; i++) {
            flows.edge(EdgeId.writes("checkout", "checkout-svc", "topic-" + i));
        }
        assertThat(flows.graph().warnings()).isEmpty();

        // when
        flows.edge(EdgeId.writes("checkout", "checkout-svc", "one-too-many"));

        // then
        var graph = flows.graph();
        assertThat(graph.edges()).hasSize(50_000);
        assertThat(graph.nodes()).extracting(FlowNode::id).doesNotContain("topic:default:one-too-many");
        assertThat(graph.warnings()).anySatisfy(warning -> assertThat(warning).contains("dropped"));
    }

    @Test
    void keepsUpdatingAndRemovingEdgesAtTheCap() {
        // given
        for (int i = 0; i < 50_000; i++) {
            flows.edge(EdgeId.writes("checkout", "checkout-svc", "topic-" + i), Duration.ofHours(2));
        }
        var first = EdgeId.writes("checkout", "checkout-svc", "topic-0");

        // when
        flows.edge(first, Duration.ofMinutes(1));

        // then
        assertThat(flows.store.flows(Window.H1, null).graph().edges()).extracting(FlowGraphEdge::to).containsExactly("topic:default:topic-0");

        // when
        flows.store.accept(FlowRecords.edgeKey(first), null);
        flows.edge(EdgeId.writes("checkout", "checkout-svc", "after-tombstone"));

        // then
        assertThat(flows.graph().edges()).hasSize(50_000).extracting(FlowGraphEdge::to).contains("topic:default:after-tombstone");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "not json",
            "[]",
            "{}",
            "{\"t\":\"other\"}",
            "{\"t\":\"edge\",\"vc\":\"default\",\"kind\":\"deletes\",\"principal\":\"p\",\"app\":\"a\",\"topic\":\"orders\"}",
            "{\"t\":\"edge\",\"vc\":\"default\",\"kind\":\"writes\",\"principal\":\"p\",\"app\":\"a\"}",
            "{\"t\":\"edge\",\"vc\":\"default\",\"kind\":\"lineage\",\"principal\":\"p\",\"app\":\"a\",\"topic\":\"orders\"}"
    })
    void ignoresARecordWithAnUnknownOrMalformedKey(String key) {
        // given
        var value = FlowRecords.edgeValue(ago(Duration.ofMinutes(1)), ago(Duration.ofMinutes(1)), "orders", null,
                java.util.List.of(), 1);

        // when / then
        assertThatCode(() -> flows.store.accept(key, value)).doesNotThrowAnyException();
        assertThat(flows.graph().edges()).isEmpty();
        assertThat(flows.store.ignoredRecords()).isEqualTo(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"not json", "{}", "{\"firstSeen\":\"yesterday\",\"lastSeen\":\"today\",\"physical\":\"orders\"}"})
    void ignoresAMalformedValueAndReadsOn(String value) {
        // when
        assertThatCode(() -> flows.store.accept(FlowRecords.edgeKey(WRITES), value)).doesNotThrowAnyException();
        flows.edge(READS);

        // then
        assertThat(flows.graph().edges()).extracting(FlowGraphEdge::kind).containsExactly(FlowEdgeKind.READS);
        assertThat(flows.store.ignoredRecords()).isEqualTo(1);
    }

    @Test
    void countsNoRecordItAppliesAsIgnored() {
        // when
        flows.edge(WRITES);
        flows.store.accept(FlowRecords.edgeKey(WRITES), null);

        // then
        assertThat(flows.store.ignoredRecords()).isZero();
    }

    /// Rate records an earlier build wrote may still be in the topic.
    @Test
    void ignoresALegacyRateRecordAndItsTombstone() {
        // given
        flows.edge(WRITES);
        var key = FlowRecords.legacyRateKey("gateway-a", WRITES);

        // when
        flows.store.accept(key, "{\"recordsPerSec\":10,\"bytesPerSec\":1000,\"at\":\"2026-12-15T12:00:00Z\"}");
        flows.store.accept(key, null);

        // then
        assertThat(flows.graph().edges()).extracting(FlowGraphEdge::kind).containsExactly(FlowEdgeKind.WRITES);
        assertThat(flows.store.ignoredRecords()).isEqualTo(2);
    }

    @Test
    void isEmptyOnceCleared() {
        // given
        flows.edge(WRITES);

        // when
        flows.store.clear();

        // then
        assertThat(flows.graph().edges()).isEmpty();
        assertThat(flows.graph().nodes()).isEmpty();
    }
}
