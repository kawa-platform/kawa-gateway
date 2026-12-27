package io.jonasg.kawa.dataflows;

import io.micrometer.core.instrument.Meter;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static io.jonasg.kawa.dataflows.FlowHarness.topic;
import static io.jonasg.kawa.test.KawaAssertions.assertThat;

/// What a gateway instance holds in memory for the edges it counted.
class FlowCaptureLimitsTest {

    private static final int CAP = 50_000;

    private final FlowHarness flows = new FlowHarness();

    @Test
    void doesNotCountANewEdgeBeyondTheCapAndCountsItAsDropped() {
        // given
        var connection = fillToTheCap();

        // when
        connection.produce(topic("one-too-many", Records.of(1)));

        // then
        assertThat(flows.capture.snapshot()).hasSize(CAP).extracting(FlowEdge::topic).doesNotContain("one-too-many");
        assertThat(dropped()).isEqualTo(1);
    }

    @Test
    void keepsCountingKnownEdgesAtTheCap() {
        // given
        var connection = fillToTheCap();

        // when
        flows.millis.addAndGet(5_000);
        connection.produce(topic("topic-0", Records.of(1)));

        // then
        assertThat(flows.capture.snapshot()).filteredOn(edge -> edge.topic().equals("topic-0"))
                .extracting(FlowEdge::lastSeen).containsExactly(Instant.ofEpochMilli(flows.millis.get()));
        assertThat(dropped()).isZero();
    }

    @Test
    void capsTheReadsKeptForEachClientHost() {
        // given
        var records = Records.of(1);

        // when
        for (int i = 0; i <= CAP; i++) {
            flows.connection("analytics", "analytics-svc", "host-" + i).fetch(List.of("orders"), topic("orders", records));
        }

        // then
        assertThat(flows.capture.snapshot()).singleElement().extracting(FlowEdge::hosts).isEqualTo(CAP);
        assertThat(dropped()).isEqualTo(1);
    }

    @Test
    void forgetsWritesAndReadsIdleForLongerThanTheRetention() {
        // given
        flows.connection("checkout", "checkout-svc", "10.0.0.1").produce(topic("orders", Records.of(1)));
        flows.connection("analytics", "analytics-svc", "10.0.0.2").fetch(List.of("orders"), topic("orders", Records.of(1)));

        // when
        flows.millis.addAndGet(Duration.ofDays(31).toMillis());

        // then
        assertThat(flows.capture.snapshot()).isEmpty();
    }

    @Test
    void makesRoomForNewEdgesByForgettingIdleOnes() {
        // given
        var connection = fillToTheCap();
        flows.millis.addAndGet(Duration.ofDays(31).toMillis());
        flows.capture.snapshot();

        // when
        connection.produce(topic("new-after-idle", Records.of(1)));

        // then
        assertThat(flows.capture.snapshot()).extracting(FlowEdge::topic).containsExactly("new-after-idle");
    }

    @Test
    void reportsTheNumberOfEdgesHeld() {
        // given
        flows.connection("checkout", "checkout-svc", "10.0.0.1")
                .produce(topic("orders", Records.of(1)), topic("payments", Records.of(1)));

        // when
        flows.capture.snapshot();

        // then
        assertThat(flows.registry.get("kawa.flows.edges").gauge().value()).isEqualTo(2);
    }

    @Test
    void tagsNoFlowMeterByApplication() {
        // given
        new FlowFlusher(new FlowGraphStoreHarness().store, flows.registry);

        // when
        flows.connection("checkout", "checkout-svc", "10.0.0.1").produce(topic("orders", Records.of(1)));
        flows.capture.snapshot();

        // then
        var meters = flows.registry.getMeters().stream().map(Meter::getId)
                .filter(id -> id.getName().startsWith("kawa.flows."))
                .toList();
        assertThat(meters).extracting(Meter.Id::getName)
                .contains("kawa.flows.edges", "kawa.flows.dropped", "kawa.flows.flush.errors");
        assertThat(meters).allSatisfy(id -> assertThat(id.getTags()).isEmpty());
    }

    private FlowHarness.Connection fillToTheCap() {
        var connection = flows.connection("checkout", "checkout-svc", "10.0.0.1");
        var records = Records.of(1);
        for (int i = 0; i < CAP; i++) {
            connection.produce(topic("topic-" + i, records));
        }
        return connection;
    }

    private double dropped() {
        return flows.registry.get("kawa.flows.dropped").counter().count();
    }
}
