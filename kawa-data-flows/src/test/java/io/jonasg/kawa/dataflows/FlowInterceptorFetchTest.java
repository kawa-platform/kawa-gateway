package io.jonasg.kawa.dataflows;

import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Set;

import static io.jonasg.kawa.dataflows.FlowHarness.failedTopic;
import static io.jonasg.kawa.dataflows.FlowHarness.topic;
import static io.jonasg.kawa.test.KawaAssertions.assertThat;

class FlowInterceptorFetchTest {

    private final FlowHarness flows = new FlowHarness();
    private final FlowHarness.Connection analytics = flows.connection("analytics", "analytics-svc", "10.0.0.2");

    @Test
    void touchesAnEdgeForRecordsReturnedFromATopic() {
        // given
        var records = Records.of(10);

        // when
        analytics.fetch(List.of("payments"), topic("payments", records));

        // then
        assertThat(flows.capture.snapshot()).containsExactly(new FlowEdge(FlowEdgeKind.READS, "default", "analytics",
                "analytics-svc", "payments", null, null, "payments",
                Instant.ofEpochMilli(flows.millis.get()), Set.of("analytics-svc"), 1));
    }

    @Test
    void countsNothingForAResponseWithoutTopics() {
        // when
        analytics.fetch(List.of("payments"));

        // then
        assertThat(flows.capture.snapshot()).isEmpty();
    }

    @Test
    void countsNothingForPartitionsWithoutRecords() {
        // when
        analytics.fetch(List.of("payments"), topic("payments", MemoryRecords.EMPTY));

        // then
        assertThat(flows.capture.snapshot()).isEmpty();
    }

    @Test
    void createsNoEdgeForAPartitionReturningOnlyACommitMarker() {
        // when
        analytics.fetch(List.of("payments"), topic("payments", Records.commitMarker()));

        // then
        assertThat(flows.capture.snapshot())
                .withFailMessage(() -> "a transaction marker was counted as a read: " + flows.capture.snapshot())
                .isEmpty();
    }

    @Test
    void leavesLastSeenForAFetchWithoutADataBatch() {
        // given
        analytics.fetch(List.of("payments"), topic("payments", Records.of(1)));
        var read = Instant.ofEpochMilli(flows.millis.get());

        // when
        flows.millis.addAndGet(5_000);
        analytics.fetch(List.of("payments"), topic("payments", MemoryRecords.EMPTY, Records.commitMarker()));

        // then
        assertThat(flows.capture.snapshot()).extracting(FlowEdge::lastSeen).containsExactly(read);
    }

    @Test
    void createsNoEdgeForAPartitionAnsweredWithAnError() {
        // when
        analytics.fetch(List.of("secret", "payments"),
                failedTopic("secret", Errors.TOPIC_AUTHORIZATION_FAILED.code(), MemoryRecords.EMPTY),
                topic("payments", Records.of(2)));

        // then
        assertThat(flows.capture.snapshot())
                .extracting(FlowEdge::topic)
                .containsExactly("payments");
    }

    @Test
    void namesTheVirtualTopicTheClientFetched() {
        // when
        analytics.fetch(List.of("eu.orders"), topic("orders", Records.of(4)));

        // then
        assertThat(flows.capture.snapshot()).singleElement().satisfies(edge -> {
            assertThat(edge.topic()).isEqualTo("eu.orders");
            assertThat(edge.physicalTopic()).isEqualTo("orders");
        });
    }

    @Test
    void namesTheVirtualTopicForAnIncrementalFetchThatLeavesItOut() {
        // given: a new session, answered with session id 7
        analytics.fetch(0, 0, 7, List.of("eu.orders"), topic("orders", Records.of(4)));

        // when
        flows.millis.addAndGet(5_000);
        analytics.fetch(7, 1, 7, List.of(), topic("orders", Records.of(3)));

        // then
        assertThat(flows.capture.snapshot()).singleElement().satisfies(edge -> {
            assertThat(edge.topic()).isEqualTo("eu.orders");
            assertThat(edge.physicalTopic()).isEqualTo("orders");
            assertThat(edge.lastSeen()).isEqualTo(Instant.ofEpochMilli(flows.millis.get()));
        });
    }

    @Test
    void namesAPlainTopicForAnIncrementalFetchThatLeavesItOut() {
        // given
        analytics.fetch(0, 0, 7, List.of("payments"), topic("payments", Records.of(4)));

        // when
        flows.millis.addAndGet(5_000);
        analytics.fetch(7, 1, 7, List.of(), topic("payments", Records.of(3)));

        // then
        assertThat(flows.capture.snapshot()).singleElement().satisfies(edge -> {
            assertThat(edge.topic()).isEqualTo("payments");
            assertThat(edge.lastSeen()).isEqualTo(Instant.ofEpochMilli(flows.millis.get()));
        });
    }
}
