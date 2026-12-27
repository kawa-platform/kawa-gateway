package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.dataflows.FlowRecords.EdgeId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;

class FlowGraphStoreFilterTest {

    private final FlowGraphStoreHarness flows = new FlowGraphStoreHarness();

    @BeforeEach
    void setUp() {
        flows.edge(EdgeId.writes("checkout", "checkout-svc", "orders"));
        flows.edge(EdgeId.reads("analytics", "analytics-svc", "orders", null));
        flows.edge(EdgeId.writes("billing", "billing", "invoices"));
        flows.edge(EdgeId.writes("shipping", "shipping", "parcels").in("emea"));
    }

    @Test
    void showsOnlyOneVirtualCluster() {
        // when
        var graph = flows.store.flows(Window.H1, "emea").graph();

        // then
        assertThat(graph.edges()).hasSize(1);
        assertThat(graph.nodes()).extracting(FlowNode::id).containsExactlyInAnyOrder("app:emea:shipping:shipping", "topic:emea:parcels");
    }
}
