package io.jonasg.kawa.dataflows;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static io.jonasg.kawa.dataflows.FlowHarness.topic;
import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static io.jonasg.kawa.test.KawaAssertions.assertThatCode;

class FlowInterceptorTest {

    private final FlowHarness flows = new FlowHarness();

    @Test
    void mergesConnectionsOfOneApplication() {
        // given
        var first = flows.connection("analytics", "analytics-svc-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11", "10.0.0.1");
        var second = flows.connection("analytics", "analytics-svc", "10.0.0.2");
        var third = flows.connection("analytics", "analytics-svc", "10.0.0.2");

        // when
        first.produce(topic("payments", Records.of(1)));
        flows.millis.addAndGet(5_000);
        second.produce(topic("payments", Records.of(2)));
        third.produce(topic("payments", Records.of(3)));

        // then
        assertThat(flows.capture.snapshot()).singleElement().satisfies(edge -> {
            assertThat(edge.application()).isEqualTo("analytics-svc");
            assertThat(edge.unidentified()).isFalse();
            assertThat(edge.lastSeen()).isEqualTo(Instant.ofEpochMilli(flows.millis.get()));
            assertThat(edge.clientIds())
                    .containsExactlyInAnyOrder("analytics-svc-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11", "analytics-svc");
            assertThat(edge.hosts()).isEqualTo(2);
        });
    }

    @Test
    void groupsLibraryDefaultsAsAnUnidentifiedApplicationOfThePrincipal() {
        // when
        flows.connection("batch", "rdkafka", "10.0.0.1").produce(topic("payments", Records.of(1)));
        flows.connection("batch", "producer-3", "10.0.0.1").produce(topic("payments", Records.of(2)));
        flows.connection("billing", "rdkafka", "10.0.0.1").produce(topic("payments", Records.of(4)));

        // then
        assertThat(flows.capture.snapshot())
                .allSatisfy(edge -> assertThat(edge.unidentified()).isTrue())
                .extracting(FlowEdge::principal)
                .containsExactlyInAnyOrder("batch", "billing");
    }

    @Test
    void keepsWritesAndReadsOfOneApplicationApart() {
        // given
        var connection = flows.connection("checkout", "checkout-svc", "10.0.0.1");

        // when
        connection.produce(topic("payments", Records.of(1)));
        connection.fetch(List.of("payments"), topic("payments", Records.of(2)));

        // then
        assertThat(flows.capture.snapshot())
                .extracting(FlowEdge::kind)
                .containsExactlyInAnyOrder(FlowEdgeKind.WRITES, FlowEdgeKind.READS);
    }

    @Test
    void countsNothingWhileTheModuleIsOff() {
        // given
        flows.dataFlows(false);
        var connection = flows.connection("checkout", "checkout-svc", "10.0.0.1");

        // when
        connection.produce(topic("payments", Records.of(1)));
        connection.fetch(List.of("payments"), topic("payments", Records.of(2)));

        // then
        assertThat(flows.capture.snapshot()).isEmpty();
    }

    @Test
    void forwardsTheRequestUnchangedAndCountsTheCaptureError() {
        // given
        var records = Records.of(1);
        flows.brokenClock.set(true);
        var connection = flows.connection("checkout", "checkout-svc", "10.0.0.1");

        // when / then
        assertThatCode(() -> {
            var forwarded = connection.produce(topic("payments", records));
            var forwardedTopic = forwarded.topicData().iterator().next();
            assertThat(forwardedTopic.name()).isEqualTo("payments");
            assertThat(forwardedTopic.partitionData().getFirst().records()).isSameAs(records);
            connection.fetch(List.of("payments"), topic("payments", records));
        }).doesNotThrowAnyException();
        assertThat(flows.captureErrors())
                .withFailMessage(() -> "no capture error was counted")
                .isPositive();
    }

    @Test
    void mergesTheEdgesOfSeveralThreadsServingTheSameApplication() throws Exception {
        // given: broker event loops answer one client's fetches, client event loops take its produces
        var connection = flows.connection("checkout", "checkout-svc", "10.0.0.1");
        int threads = 4;
        int requests = 1_000;
        var records = Records.of(1);

        // when
        try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
            var work = new ArrayList<CompletableFuture<Void>>();
            for (int t = 0; t < threads; t++) {
                work.add(CompletableFuture.runAsync(() -> {
                    for (int i = 0; i < requests; i++) {
                        connection.produce(topic("payments", records));
                        connection.fetch(List.of("payments"), topic("payments", records));
                        // readers merge while writers write
                        if (i % 100 == 0) {
                            flows.capture.snapshot();
                        }
                    }
                }, executor));
            }
            CompletableFuture.allOf(work.toArray(CompletableFuture[]::new)).get();
        }

        // then
        assertThat(flows.capture.snapshot())
                .extracting(FlowEdge::kind)
                .containsExactlyInAnyOrder(FlowEdgeKind.WRITES, FlowEdgeKind.READS);
        assertThat(flows.captureErrors()).isZero();
    }
}
