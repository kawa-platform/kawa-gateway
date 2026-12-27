package io.jonasg.kawa.dataflows;

import org.junit.jupiter.api.Test;

import java.util.List;

import static io.jonasg.kawa.dataflows.FlowHarness.topic;
import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static io.jonasg.kawa.test.KawaAssertions.tuple;

class FlowInterceptorStreamsTest {

    private final FlowHarness flows = new FlowHarness();

    @Test
    void countsEveryClientOfAStreamsApplicationTowardIt() {
        // when: two instances with four stream threads between them
        for (int instance = 1; instance <= 2; instance++) {
            var process = "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a1" + instance;
            var host = "10.0.0." + instance;
            for (int thread = 1; thread <= 2; thread++) {
                var streamThread = process + "-StreamThread-" + thread;
                flows.connection("billing", streamThread + "-consumer", host)
                        .fetch(List.of("orders"), topic("orders", Records.of(1)));
                flows.connection("billing", streamThread + "-restore-consumer", host)
                        .fetch(List.of("billing-totals-changelog"), topic("billing-totals-changelog", Records.of(1)));
                flows.connection("billing", streamThread + "-producer", host)
                        .produce(topic("invoices", Records.of(1)));
            }
            flows.connection("billing", process + "-admin", host).offsetFetch("billing", "orders");
        }

        // then
        assertThat(flows.capture.snapshot())
                .extracting(FlowEdge::application, FlowEdge::kind, FlowEdge::topic)
                .containsExactlyInAnyOrder(
                        tuple("billing", FlowEdgeKind.READS, "orders"),
                        tuple("billing", FlowEdgeKind.READS, "billing-totals-changelog"),
                        tuple("billing", FlowEdgeKind.WRITES, "invoices"));
    }
}
