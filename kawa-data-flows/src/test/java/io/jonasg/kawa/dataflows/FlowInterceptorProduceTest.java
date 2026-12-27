package io.jonasg.kawa.dataflows;

import org.apache.kafka.common.record.internal.MemoryRecords;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Set;

import static io.jonasg.kawa.dataflows.FlowHarness.topic;
import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static io.jonasg.kawa.test.KawaAssertions.tuple;

class FlowInterceptorProduceTest {

    private final FlowHarness flows = new FlowHarness();

    @Test
    void touchesAnEdgeForRecordsWrittenToATopic() {
        // given
        var records = Records.of(100);

        // when
        flows.connection("checkout", "checkout-svc-1", "10.0.0.1").produce(topic("payments", records));

        // then
        assertThat(flows.capture.snapshot()).containsExactly(new FlowEdge(FlowEdgeKind.WRITES, "default", "checkout",
                "checkout-svc", "payments", null, null, "payments",
                Instant.ofEpochMilli(flows.millis.get()), Set.of("checkout-svc-1"), 1));
    }

    @Test
    void touchesTheEdgeWhenAnyPartitionCarriesRecords() {
        // when
        flows.connection("checkout", "checkout-svc", "10.0.0.1")
                .produce(topic("payments", MemoryRecords.EMPTY, Records.commitMarker(), Records.of(3)));

        // then
        assertThat(flows.capture.snapshot()).extracting(FlowEdge::topic).containsExactly("payments");
    }

    @Test
    void touchesNothingForAWriteWithoutADataBatch() {
        // given
        var connection = flows.connection("checkout", "checkout-svc", "10.0.0.1");
        connection.produce(topic("payments", Records.of(1)));
        var written = Instant.ofEpochMilli(flows.millis.get());

        // when
        flows.millis.addAndGet(5_000);
        connection.produce(topic("payments", MemoryRecords.EMPTY, Records.commitMarker()),
                topic("refunds", Records.commitMarker()));

        // then
        assertThat(flows.capture.snapshot())
                .extracting(FlowEdge::topic, FlowEdge::lastSeen)
                .containsExactly(tuple("payments", written));
    }

    @Test
    void keepsAnEdgePerTopic() {
        // when
        flows.connection("checkout", "checkout-svc", "10.0.0.1")
                .produce(topic("payments", Records.of(1)), topic("refunds", Records.of(2)));

        // then
        assertThat(flows.capture.snapshot())
                .extracting(FlowEdge::topic)
                .containsExactlyInAnyOrder("payments", "refunds");
    }

    @Test
    void movesLastSeenToTheLatestWrite() {
        // given
        var connection = flows.connection("checkout", "checkout-svc", "10.0.0.1");
        connection.produce(topic("payments", Records.of(1)));

        // when
        flows.millis.addAndGet(5_000);
        connection.produce(topic("payments", Records.of(1)));

        // then
        assertThat(flows.capture.snapshot()).singleElement()
                .extracting(FlowEdge::lastSeen)
                .isEqualTo(Instant.ofEpochMilli(flows.millis.get()));
    }

    @Test
    void namesTheVirtualTopicTheClientUsedAndCarriesItsPhysicalTopic() {
        // given
        var connection = flows.connection("checkout", "checkout-svc", "10.0.0.1");

        // when
        var forwarded = connection.produce(topic("eu.orders", Records.of(3)));

        // then
        assertThat(forwarded.topicData().iterator().next().name()).isEqualTo("orders");
        assertThat(flows.capture.snapshot()).singleElement().satisfies(edge -> {
            assertThat(edge.topic()).isEqualTo("eu.orders");
            assertThat(edge.physicalTopic()).isEqualTo("orders");
        });
    }
}
