package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.dataflows.FlowRecords.EdgeId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static io.jonasg.kawa.test.KawaAssertions.tuple;

/// Kafka Streams applications and Kafka Connect connectors in the graph.
class FlowGraphStoreApplicationsTest {

    private static final String UUID = "0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11";
    private static final String CONSUMER = "billing-" + UUID + "-StreamThread-1-consumer";
    private static final String PRODUCER = "billing-" + UUID + "-StreamThread-1-producer";
    private static final String BILLING = "app:default:billing:billing";
    private static final String REPARTITION = "billing-by-customer-repartition";
    private static final String CHANGELOG = "billing-totals-changelog";

    private final FlowGraphStoreHarness flows = new FlowGraphStoreHarness();

    @Test
    void foldsTheInternalTopicsOfAStreamsApplicationIntoItsNode() {
        // when
        billingPipeline();

        // then
        var graph = flows.graph();
        assertThat(graph.nodes()).extracting(FlowNode::id)
                .containsExactlyInAnyOrder(BILLING, "topic:default:orders", "topic:default:invoices");
        assertThat(graph.edges()).extracting(FlowGraphEdge::from, FlowGraphEdge::to, FlowGraphEdge::kind)
                .containsExactlyInAnyOrder(
                        tuple("topic:default:orders", BILLING, FlowEdgeKind.READS),
                        tuple(BILLING, "topic:default:invoices", FlowEdgeKind.WRITES),
                        tuple("topic:default:orders", "topic:default:invoices", FlowEdgeKind.LINEAGE));
    }

    @Test
    void keepsTheLineageExactWhenBothHopsThroughARepartitionTopicAreTransactions() {
        // given
        billingPipeline();

        // when: exactly-once processing records each hop through the repartition topic
        flows.edgeBy(EdgeId.lineage("billing", "billing", "orders", REPARTITION), PRODUCER);
        flows.edgeBy(EdgeId.lineage("billing", "billing", REPARTITION, "invoices"), PRODUCER);
        flows.edgeBy(EdgeId.lineage("billing", "billing", "orders", CHANGELOG), PRODUCER);

        // then
        assertThat(flows.graph().edges())
                .filteredOn(edge -> edge.kind() == FlowEdgeKind.LINEAGE)
                .extracting(FlowGraphEdge::from, FlowGraphEdge::to, FlowGraphEdge::basis, FlowGraphEdge::via)
                .containsExactly(tuple("topic:default:orders", "topic:default:invoices", LineageBasis.TRANSACTION, BILLING));
        assertThat(flows.graph().nodes()).extracting(FlowNode::id)
                .doesNotContain("topic:default:" + REPARTITION, "topic:default:" + CHANGELOG);
    }

    @ParameterizedTest
    @CsvSource({
            "orders, billing-by-customer-repartition",
            "billing-by-customer-repartition, invoices",
    })
    void infersTheLineageWhenOnlyOneHopThroughARepartitionTopicIsATransaction(String from, String to) {
        // given
        billingPipeline();

        // when
        flows.edgeBy(EdgeId.lineage("billing", "billing", from, to), PRODUCER);

        // then
        assertThat(flows.graph().edges())
                .filteredOn(edge -> edge.kind() == FlowEdgeKind.LINEAGE)
                .extracting(FlowGraphEdge::from, FlowGraphEdge::to, FlowGraphEdge::basis)
                .containsExactly(tuple("topic:default:orders", "topic:default:invoices", LineageBasis.INFERRED));
    }

    /// Streams names internal topics after its `application.id`, which is its consumer group, whatever its `client.id`.
    @Test
    void foldsTheInternalTopicsNamedAfterTheGroupOfAStreamsApplication() {
        // given
        var consumer = "billing-client-StreamThread-1-consumer";
        var producer = "billing-client-StreamThread-1-producer";

        // when
        flows.edgeBy(EdgeId.reads("billing", "billing-client", "orders", "billing"), consumer);
        flows.edgeBy(EdgeId.writes("billing", "billing-client", REPARTITION), producer);
        flows.edgeBy(EdgeId.reads("billing", "billing-client", REPARTITION, "billing"), consumer);
        flows.edgeBy(EdgeId.writes("billing", "billing-client", CHANGELOG), producer);

        // then
        assertThat(flows.graph().nodes()).extracting(FlowNode::id)
                .containsExactlyInAnyOrder("app:default:billing:billing-client", "topic:default:orders");
    }

    @Test
    void foldsAnInternalTopicIntoTheApplicationWithTheLongestMatchingName() {
        // given
        billingPipeline();
        var topic = "billing-eu-totals-changelog";

        // when
        flows.edgeBy(EdgeId.writes("billing", "billing-eu", topic), "billing-eu-StreamThread-1-producer");

        // then
        assertThat(flows.graph().nodes()).extracting(FlowNode::id).doesNotContain("topic:default:" + topic);
    }

    @ParameterizedTest
    @ValueSource(strings = {"reads", "writes"})
    void keepsAnInternalLookingTopicThatAnotherApplicationUses(String use) {
        // given
        billingPipeline();

        // when
        flows.edgeBy(use.equals("reads")
                ? EdgeId.reads("audit", "audit", CHANGELOG, null)
                : EdgeId.writes("audit", "audit", CHANGELOG), "audit-1");

        // then
        assertThat(flows.graph().nodes()).extracting(FlowNode::id).contains("topic:default:" + CHANGELOG);
        assertThat(flows.graph().nodes()).extracting(FlowNode::id).doesNotContain("topic:default:" + REPARTITION);
        assertThat(flows.graph().edges()).extracting(FlowGraphEdge::from, FlowGraphEdge::to)
                .contains(tuple(BILLING, "topic:default:" + CHANGELOG));
    }

    @Test
    void keepsATopicNamedLikeAnInternalOneOfAnApplicationThatIsNotStreams() {
        // when
        flows.edgeBy(EdgeId.writes("billing", "billing", CHANGELOG), "billing-1");

        // then
        assertThat(flows.graph().nodes()).extracting(FlowNode::id).contains("topic:default:" + CHANGELOG);
    }

    @Test
    void keepsATopicThatOnlyStartsOrEndsLikeAnInternalOne() {
        // given
        billingPipeline();

        // when
        flows.edgeBy(EdgeId.writes("billing", "billing", "billing-totals"), PRODUCER);
        flows.edgeBy(EdgeId.writes("billing", "billing", "shipping-changelog"), PRODUCER);

        // then
        assertThat(flows.graph().nodes()).extracting(FlowNode::id)
                .contains("topic:default:billing-totals", "topic:default:shipping-changelog");
    }

    @Test
    void foldsOnlyWithinTheVirtualClusterOfTheStreamsApplication() {
        // given
        billingPipeline();

        // when
        flows.edgeBy(EdgeId.writes("audit", "audit", CHANGELOG).in("emea"), "audit-1");

        // then
        assertThat(flows.graph().nodes()).extracting(FlowNode::id)
                .contains("topic:emea:" + CHANGELOG)
                .doesNotContain("topic:default:" + CHANGELOG);
    }

    /// billing reads orders, repartitions, keeps a changelog and writes invoices.
    private void billingPipeline() {
        flows.edgeBy(EdgeId.reads("billing", "billing", "orders", "billing"), CONSUMER);
        flows.edgeBy(EdgeId.writes("billing", "billing", REPARTITION), PRODUCER);
        flows.edgeBy(EdgeId.reads("billing", "billing", REPARTITION, "billing"), CONSUMER);
        flows.edgeBy(EdgeId.writes("billing", "billing", CHANGELOG), PRODUCER);
        flows.edgeBy(EdgeId.writes("billing", "billing", "invoices"), PRODUCER);
    }
}
