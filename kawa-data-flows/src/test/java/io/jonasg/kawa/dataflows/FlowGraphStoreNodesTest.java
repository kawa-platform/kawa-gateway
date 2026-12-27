package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.dataflows.FlowRecords.EdgeId;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static io.jonasg.kawa.dataflows.FlowGraphStoreHarness.ago;
import static io.jonasg.kawa.test.KawaAssertions.assertThat;

class FlowGraphStoreNodesTest {

    private final FlowGraphStoreHarness flows = new FlowGraphStoreHarness();

    @Test
    void showsAnApplicationAndATopicNodeWithTheirVirtualCluster() {
        // when
        flows.edge(EdgeId.writes("checkout", "checkout-svc", "orders").in("emea"));

        // then
        assertThat(flows.graph().nodes()).containsExactlyInAnyOrder(
                new FlowNode("app:emea:checkout:checkout-svc", FlowNodeKind.APPLICATION, "checkout-svc", "emea", false, null, false),
                new FlowNode("topic:emea:orders", FlowNodeKind.TOPIC, "orders", "emea", false, null, false));
    }

    @Test
    void keepsTheSameNamesInTwoVirtualClustersApart() {
        // when
        flows.edge(EdgeId.writes("checkout", "checkout-svc", "orders"));
        flows.edge(EdgeId.writes("checkout", "checkout-svc", "orders").in("emea"));
        flows.edge(EdgeId.writes("batch", null, "orders").in("emea"));

        // then
        assertThat(flows.graph().nodes()).extracting(FlowNode::id)
                .withFailMessage(() -> "Nodes of the two virtual clusters were not kept apart")
                .containsExactlyInAnyOrder("app:default:checkout:checkout-svc", "topic:default:orders",
                        "app:emea:checkout:checkout-svc", "topic:emea:orders", "unidentified:emea:batch");
    }

    @Test
    void showsAVirtualTopicLinkedToItsPhysicalTopic() {
        // when
        flows.edge(EdgeId.reads("analytics", "analytics-svc", "eu.orders", null),
                ago(Duration.ofMinutes(1)), ago(Duration.ofMinutes(1)), "orders");

        // then
        assertThat(flows.graph().nodes()).contains(
                new FlowNode("topic:default:eu.orders", FlowNodeKind.TOPIC, "eu.orders", "default", true, "topic:default:orders", false),
                new FlowNode("topic:default:orders", FlowNodeKind.TOPIC, "orders", "default", false, null, false));
        assertThat(flows.graph().edges()).extracting(FlowGraphEdge::from).containsExactly("topic:default:eu.orders");
    }

    @Test
    void showsAnApplicationWithoutAUsableClientIdAsThePrincipalsUnidentifiedOne() {
        // when
        flows.edge(EdgeId.writes("batch", null, "orders"));

        // then
        assertThat(flows.graph().nodes()).contains(
                new FlowNode("unidentified:default:batch", FlowNodeKind.APPLICATION, "batch", "default", false, null, true));
        assertThat(flows.graph().edges()).extracting(FlowGraphEdge::from).containsExactly("unidentified:default:batch");
    }

    @Test
    void showsATopicOnceWhenSeveralApplicationsUseIt() {
        // when
        flows.edge(EdgeId.writes("checkout", "checkout-svc", "orders"));
        flows.edge(EdgeId.reads("analytics", "analytics-svc", "orders", null));

        // then
        assertThat(flows.graph().nodes()).extracting(FlowNode::id)
                .containsExactlyInAnyOrder("app:default:checkout:checkout-svc", "app:default:analytics:analytics-svc", "topic:default:orders");
    }
}
