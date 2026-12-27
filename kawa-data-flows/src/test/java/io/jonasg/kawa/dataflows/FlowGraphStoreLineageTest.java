package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.dataflows.FlowRecords.EdgeId;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static io.jonasg.kawa.dataflows.FlowGraphStoreHarness.ago;
import static io.jonasg.kawa.test.KawaAssertions.assertThat;

class FlowGraphStoreLineageTest {

    private static final EdgeId READS_ORDERS = EdgeId.reads("billing", "billing", "orders", "billing");
    private static final EdgeId WRITES_OUT = EdgeId.writes("billing", "billing", "analytics-out");

    private final FlowGraphStoreHarness flows = new FlowGraphStoreHarness();

    @Test
    void infersLineageFromTheTopicAnApplicationReadsToTheOneItWrites() {
        // when
        flows.edge(READS_ORDERS, ago(Duration.ofDays(3)), ago(Duration.ofMinutes(10)), "orders");
        flows.edge(WRITES_OUT, ago(Duration.ofDays(2)), ago(Duration.ofMinutes(2)), "analytics-out");

        // then
        assertThat(lineage()).singleElement().satisfies(edge -> {
            assertThat(edge.from()).isEqualTo("topic:default:orders");
            assertThat(edge.to()).isEqualTo("topic:default:analytics-out");
            assertThat(edge.basis()).isEqualTo(LineageBasis.INFERRED);
            assertThat(edge.via()).isEqualTo("app:default:billing:billing");
            assertThat(edge.firstSeen()).isEqualTo(ago(Duration.ofDays(3)));
            assertThat(edge.lastSeen()).isEqualTo(ago(Duration.ofMinutes(2)));
        });
    }

    @Test
    void showsOnlyTheTransactionalLineageOfAPair() {
        // given
        flows.edge(READS_ORDERS);
        flows.edge(WRITES_OUT);

        // when
        flows.edge(EdgeId.lineage("billing", "billing", "orders", "analytics-out"));

        // then
        assertThat(lineage())
                .extracting(FlowGraphEdge::from, FlowGraphEdge::to, FlowGraphEdge::basis, FlowGraphEdge::via)
                .containsExactly(org.assertj.core.api.Assertions.tuple(
                        "topic:default:orders", "topic:default:analytics-out", LineageBasis.TRANSACTION, "app:default:billing:billing"));
    }

    @Test
    void infersNothingFromTwoApplications() {
        // when
        flows.edge(READS_ORDERS);
        flows.edge(EdgeId.writes("billing", "invoicer", "analytics-out"));

        // then
        assertThat(lineage()).isEmpty();
    }

    @Test
    void infersNothingFromTheSameApplicationNameOfTwoPrincipals() {
        // when
        flows.edge(READS_ORDERS);
        flows.edge(EdgeId.writes("other", "billing", "analytics-out"));

        // then
        assertThat(lineage()).isEmpty();
    }

    @Test
    void infersNothingWhenOneSideIsOutsideTheWindow() {
        // given
        flows.edge(READS_ORDERS, Duration.ofHours(2));
        flows.edge(WRITES_OUT);

        // when
        var graph = flows.store.flows(Window.H1, null).graph();

        // then
        assertThat(graph.edges()).extracting(FlowGraphEdge::kind).containsExactly(FlowEdgeKind.WRITES);
    }

    @Test
    void forgetsInferredLineageWhenTheReadIsRemoved() {
        // given
        flows.edge(READS_ORDERS);
        flows.edge(WRITES_OUT);
        assertThat(lineage()).hasSize(1);

        // when
        flows.store.accept(FlowRecords.edgeKey(READS_ORDERS), null);

        // then
        assertThat(lineage()).isEmpty();
    }

    @Test
    void infersNoLineageFromATopicToItself() {
        // when
        flows.edge(READS_ORDERS);
        flows.edge(EdgeId.writes("billing", "billing", "orders"));

        // then
        assertThat(lineage()).isEmpty();
    }

    @Test
    void infersNoLineageForAnUnidentifiedApplication() {
        // when
        flows.edge(EdgeId.reads("batch", null, "orders", null));
        flows.edge(EdgeId.writes("batch", null, "analytics-out"));

        // then
        assertThat(lineage()).isEmpty();
    }

    @Test
    void infersNothingForAPairWithTransactionalLineageOutsideTheWindow() {
        // given
        flows.edge(READS_ORDERS);
        flows.edge(WRITES_OUT);
        flows.edge(EdgeId.lineage("billing", "billing", "orders", "analytics-out"), Duration.ofHours(2));

        // when
        var graph = flows.store.flows(Window.H1, null).graph();

        // then
        assertThat(graph.edges()).extracting(FlowGraphEdge::kind)
                .containsExactlyInAnyOrder(FlowEdgeKind.READS, FlowEdgeKind.WRITES);
    }

    @Test
    void infersLineageAgainOnceTheTransactionalOneIsPastRetention() {
        // given
        flows.edge(READS_ORDERS);
        flows.edge(WRITES_OUT);
        flows.edge(EdgeId.lineage("billing", "billing", "orders", "analytics-out"), Duration.ofHours(2));

        // when
        flows.retention = Duration.ofHours(1);

        // then
        assertThat(lineage()).extracting(FlowGraphEdge::basis).containsExactly(LineageBasis.INFERRED);
    }

    private java.util.List<FlowGraphEdge> lineage() {
        return flows.graph().edges().stream().filter(edge -> edge.kind() == FlowEdgeKind.LINEAGE).toList();
    }
}
