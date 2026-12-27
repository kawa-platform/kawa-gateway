package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.dataflows.FlowRecords.EdgeId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;

import static io.jonasg.kawa.dataflows.FlowGraphStoreHarness.ago;
import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static io.jonasg.kawa.test.KawaAssertions.tuple;

/// System topics, the brokers' and tools' own, are left out.
class FlowGraphStoreSystemTopicsTest {

    private static final String APP = "app:default:billing:billing";

    private final FlowGraphStoreHarness flows = new FlowGraphStoreHarness();

    @ParameterizedTest
    @ValueSource(strings = {
            "__consumer_offsets", "__transaction_state", "__kawa_flows", "__anything",
            "_schemas", "connect-configs", "connect-offsets", "connect-status"
    })
    void leavesOutASystemTopicAndItsEdges(String topic) {
        // given
        flows.edge(EdgeId.writes("billing", "billing", "orders"));
        flows.edge(EdgeId.writes("tool", "tool", topic));
        flows.edge(EdgeId.reads("tool", "tool", topic, null));

        // when
        var graph = flows.graph();

        // then
        assertThat(graph.nodes()).extracting(FlowNode::id).containsExactlyInAnyOrder(APP, "topic:default:orders");
        assertThat(graph.edges()).extracting(FlowGraphEdge::from, FlowGraphEdge::to)
                .containsExactly(tuple(APP, "topic:default:orders"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"_schemas-backup", "_private", "my__topic", "connect-offset", "connect-configs-archive"})
    void keepsATopicThatOnlyResemblesASystemTopic(String topic) {
        // when
        flows.edge(EdgeId.writes("billing", "billing", topic));

        // then
        assertThat(flows.graph().nodes()).extracting(FlowNode::id).contains("topic:default:" + topic);
    }

    @Test
    void infersNoLineageFromOrToASystemTopic() {
        // given
        flows.edge(EdgeId.reads("billing", "billing", "orders", null));
        flows.edge(EdgeId.reads("billing", "billing", "_schemas", null));
        flows.edge(EdgeId.writes("billing", "billing", "invoices"));
        flows.edge(EdgeId.writes("billing", "billing", "connect-status"));

        // when / then
        assertThat(lineage(flows.graph()))
                .extracting(FlowGraphEdge::from, FlowGraphEdge::to)
                .containsExactly(tuple("topic:default:orders", "topic:default:invoices"));
    }

    @Test
    void leavesOutTransactionalLineageFromOrToASystemTopic() {
        // when
        flows.edge(EdgeId.lineage("billing", "billing", "__consumer_offsets", "invoices"));
        flows.edge(EdgeId.lineage("billing", "billing", "orders", "_schemas"));

        // then
        assertThat(flows.graph().edges()).isEmpty();
        assertThat(flows.graph().nodes()).isEmpty();
    }

    @Test
    void summarizesWithoutSystemTopics() {
        // given: a tool without a client id of its own that only touches system topics, and one that does more
        flows.edge(EdgeId.writes("registry", null, "_schemas"));
        flows.edge(EdgeId.writes("batch", null, "orders"));
        flows.edge(EdgeId.reads("batch", null, "__consumer_offsets", null));

        // when
        var summary = FlowSummary.of(flows.graph());

        // then
        assertThat(flows.graph().nodes()).filteredOn(FlowNode::unidentified).extracting(FlowNode::id)
                .containsExactly("unidentified:default:batch");
        assertThat(summary.topicsWithoutReader()).containsExactly("topic:default:orders");
        assertThat(summary.topicsWithoutWriter()).isEmpty();
    }

    @Test
    void showsTheWritersAndReadersOfASystemTopicAskedAbout() {
        // given
        flows.edge(EdgeId.writes("registry", "registry", "_schemas"));
        flows.edge(EdgeId.reads("registry", "registry", "_schemas", null));

        // when
        var topicFlows = TopicFlows.of(flows.store.flowsAround(Window.H24, "_schemas").graph(), "_schemas", 1);

        // then
        assertThat(topicFlows.writers()).hasSize(1);
        assertThat(topicFlows.readers()).hasSize(1);
    }

    @Test
    void leavesSystemTopicsOutOfTheDownstreamChainsOfAnotherTopic() {
        // given: billing writes a system topic, which another application reads, and invoices
        flows.edge(EdgeId.reads("billing", "billing", "orders", null));
        flows.edge(EdgeId.writes("billing", "billing", "_schemas"));
        flows.edge(EdgeId.reads("registry", "registry", "_schemas", null));
        flows.edge(EdgeId.writes("billing", "billing", "invoices"));

        // when
        var topicFlows = TopicFlows.of(flows.store.flowsAround(Window.H24, "orders").graph(), "orders", 3);

        // then
        assertThat(topicFlows.downstream()).containsExactly(java.util.List.of(APP, "topic:default:invoices"));
    }

    @Test
    void countsReadersOfThePhysicalTopicForAVirtualTopicWrittenThrough() {
        // given
        virtualWrite("eu.payments", "payments");
        flows.edge(EdgeId.reads("ledger", "ledger", "payments", null));

        // when
        var summary = FlowSummary.of(flows.graph());

        // then
        assertThat(summary.topicsWithoutReader()).isEmpty();
        assertThat(summary.topicsWithoutWriter()).isEmpty();
    }

    @Test
    void listsAVirtualTopicWithoutAReaderWhenNeitherItNorItsPhysicalTopicIsRead() {
        // when
        virtualWrite("eu.payments", "payments");

        // then
        assertThat(FlowSummary.of(flows.graph()).topicsWithoutReader()).contains("topic:default:eu.payments");
    }

    @Test
    void countsWritersOfThePhysicalTopicForAVirtualTopicReadFromIt() {
        // given
        flows.edge(EdgeId.writes("checkout", "checkout-svc", "orders"));
        virtualRead("eu.orders", "orders");

        // when
        var summary = FlowSummary.of(flows.graph());

        // then
        assertThat(summary.topicsWithoutWriter()).isEmpty();
        assertThat(summary.topicsWithoutReader()).isEmpty();
    }

    @Test
    void listsAVirtualTopicWithoutAWriterWhenNeitherItNorItsPhysicalTopicIsWritten() {
        // when
        virtualRead("eu.orders", "orders");

        // then
        assertThat(FlowSummary.of(flows.graph()).topicsWithoutWriter()).contains("topic:default:eu.orders");
    }

    private void virtualRead(String topic, String physical) {
        var seen = ago(Duration.ofMinutes(1));
        flows.edge(EdgeId.reads("audit", "audit", topic, null), seen, seen, physical);
    }

    private void virtualWrite(String topic, String physical) {
        var seen = ago(Duration.ofMinutes(1));
        flows.edge(EdgeId.writes("billing", "billing", topic), seen, seen, physical);
    }

    private static java.util.List<FlowGraphEdge> lineage(FlowGraph graph) {
        return graph.edges().stream().filter(edge -> edge.kind() == FlowEdgeKind.LINEAGE).toList();
    }
}
