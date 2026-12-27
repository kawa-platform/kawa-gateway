package io.jonasg.kawa.http.flows;

import io.jonasg.kawa.http.AdminHttpSliceTestBase;
import io.jonasg.kawa.http.FakeDynamicConfigRepository;
import io.jonasg.kawa.http.FlowRecordMother;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.List;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static net.javacrumbs.jsonunit.assertj.JsonAssertions.assertThatJson;
import static net.javacrumbs.jsonunit.assertj.JsonAssertions.json;
import static net.javacrumbs.jsonunit.core.Option.IGNORING_ARRAY_ORDER;

/// Slice tests for [GetTopicFlowsHandler].
class GetTopicFlowsSliceTest extends AdminHttpSliceTestBase {

    private static final String BILLING_CHAIN = """
            ["app:default:billing:billing","topic:default:invoices","app:default:email:email-svc"]""";
    private static final String TWO_HOP_CHAIN = """
            ["app:default:billing:billing","topic:default:invoices","app:default:email:email-svc",
            "topic:default:notifications","app:default:sms:sms-gateway"]""";

    private final FlowRecordMother flows = new FlowRecordMother(flowGraph);

    @BeforeEach
    void switchDataFlowsOn() {
        repository = new FakeDynamicConfigRepository(FlowRecordMother.dataFlowsOn());
    }

    /// `orders` has one writer and three readers; `billing` writes on to `invoices`, and `email-svc` to `notifications`.
    private void ordersPipeline() {
        flows.writes("checkout", "checkout-svc", "orders");
        flows.reads("billing", "billing", "orders", "billing");
        flows.reads("analytics", "analytics-svc", "orders", "analytics");
        flows.reads("audit", "audit", "orders", "audit");
        flows.writes("billing", "billing", "invoices");
        flows.reads("email", "email-svc", "invoices", "email");
        flows.writes("email", "email-svc", "notifications");
        flows.reads("sms", "sms-gateway", "notifications", "sms");
    }

    @Test
    void countsTheReadersAndWritersAndNamesTheDownstreamChain() throws Exception {
        // given
        ordersPipeline();
        startServer();

        // when
        var flowsResp = send("GET", "/topics/orders/flows?window=1h&hops=1");

        // then
        assertThat(flowsResp).hasStatusCode(200);
        assertThatJson(flowsResp.body()).inPath("topic").isEqualTo("orders");
        assertThatJson(flowsResp.body()).inPath("window").isString().isEqualTo("1h");
        assertThatJson(flowsResp.body()).inPath("generatedAt").isString();
        assertThatJson(flowsResp.body()).inPath("warnings").isArray().isEmpty();
        assertThatJson(flowsResp.body()).inPath("impact.readers").isEqualTo(3);
        assertThatJson(flowsResp.body()).inPath("impact.writers").isEqualTo(1);
        assertThatJson(flowsResp.body()).inPath("impact.downstream").isArray().contains(json(BILLING_CHAIN));
        assertThat(flowsResp.body()).doesNotContain("topic:default:notifications");
        assertThatJson(flowsResp.body()).when(IGNORING_ARRAY_ORDER).inPath("readers[*].node.id")
                .isEqualTo(List.of("app:default:billing:billing", "app:default:analytics:analytics-svc", "app:default:audit:audit"));
    }

    @Test
    void countsAnApplicationReadingUnderTwoGroupsAsOneReader() throws Exception {
        // given
        flows.reads("analytics", "analytics-svc", "orders", "analytics");
        flows.reads("analytics", "analytics-svc", "orders", "replay");
        startServer();

        // when
        var flowsResp = send("GET", "/topics/orders/flows");

        // then
        assertThatJson(flowsResp.body()).when(IGNORING_ARRAY_ORDER).inPath("readers[*].edge.group")
                .isEqualTo(List.of("analytics", "replay"));
        assertThatJson(flowsResp.body()).inPath("impact.readers").isEqualTo(1);
    }

    @Test
    void countsTheReadersAndWritersOfATopicsVirtualTopics() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        flows.writesVirtual("legacy", "legacy-job", "eu.orders", "orders");
        flows.readsVirtual("billing", "billing", "eu.orders", "orders");
        flows.writes("billing", "billing", "invoices");
        flows.readsVirtual("email", "email-svc", "eu.invoices", "invoices");
        startServer();

        // when
        var flowsResp = send("GET", "/topics/orders/flows");

        // then
        assertThatJson(flowsResp.body()).when(IGNORING_ARRAY_ORDER).inPath("writers[*].edge.to")
                .isEqualTo(List.of("topic:default:orders", "topic:default:eu.orders"));
        assertThatJson(flowsResp.body()).inPath("readers[*].edge.from").isEqualTo(List.of("topic:default:eu.orders"));
        assertThatJson(flowsResp.body()).inPath("readers[*].node.id").isEqualTo(List.of("app:default:billing:billing"));
        assertThatJson(flowsResp.body()).inPath("impact.writers").isEqualTo(2);
        assertThatJson(flowsResp.body()).inPath("impact.readers").isEqualTo(1);
        assertThatJson(flowsResp.body()).inPath("impact.downstream").isArray().contains(json(BILLING_CHAIN));
    }

    @ParameterizedTest
    @CsvSource({"100, 0", "101, 1"})
    void leavesOutDownstreamChainsBeyondAHundredAndWarns(int chains, int warnings) throws Exception {
        // given
        for (int i = 0; i < chains; i++) {
            flows.reads("app-" + i, "app-" + i, "orders", null);
            flows.writes("app-" + i, "app-" + i, "out-" + i);
            flows.reads("sink-" + i, "sink-" + i, "out-" + i, null);
        }
        startServer();

        // when
        var flowsResp = send("GET", "/topics/orders/flows");

        // then
        assertThat(flowsResp).hasStatusCode(200);
        assertThatJson(flowsResp.body()).inPath("impact.downstream").isArray().hasSize(100);
        assertThatJson(flowsResp.body()).inPath("impact.readers").isEqualTo(chains);
        assertThatJson(flowsResp.body()).inPath("warnings").isArray().hasSize(warnings)
                .allSatisfy(warning -> assertThat(String.valueOf(warning)).contains("downstream"));
    }

    @Test
    void listsEachWriterWithItsEdge() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        startServer();

        // when
        var flowsResp = send("GET", "/topics/orders/flows");

        // then
        assertThatJson(flowsResp.body()).inPath("writers").isEqualTo("""
                [{
                  "node": {"id":"app:default:checkout:checkout-svc","kind":"application","label":"checkout-svc","virtualCluster":"default",
                           "unidentified":false,"identities":[{"principal":"checkout","clientId":"checkout-svc-1"}]},
                  "edge": {"from":"app:default:checkout:checkout-svc","to":"topic:default:orders","kind":"writes",
                           "firstSeen":"2026-12-14T12:00:00Z","lastSeen":"2026-12-15T11:59:00Z"}
                }]
                """);
        assertThatJson(flowsResp.body()).inPath("readers").isArray().isEmpty();
    }

    @Test
    void addsTheNextHopWhenAskedForTwo() throws Exception {
        // given
        ordersPipeline();
        startServer();

        // when
        var flowsResp = send("GET", "/topics/orders/flows?hops=2");

        // then
        assertThatJson(flowsResp.body()).inPath("impact.downstream").isArray().contains(json(TWO_HOP_CHAIN));
        assertThatJson(flowsResp.body()).inPath("impact.readers").isEqualTo(3);
    }

    @Test
    void answersWhenTheDownstreamLoopsBackToTheTopic() throws Exception {
        // given
        flows.reads("billing", "billing", "orders", null);
        flows.writes("billing", "billing", "orders");
        startServer();

        // when
        var flowsResp = send("GET", "/topics/orders/flows?hops=5");

        // then
        assertThat(flowsResp).hasStatusCode(200);
    }

    @Test
    void returnsEmptyListsForATopicWithoutFlowsInTheWindow() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders", FLOWS_NOW.minus(Duration.ofHours(2)));
        startServer();

        // when
        var flowsResp = send("GET", "/topics/orders/flows");

        // then
        assertThat(flowsResp).hasStatusCode(200);
        assertThatJson(flowsResp.body()).isEqualTo("""
                {"topic":"orders","window":"1h","generatedAt":"${json-unit.any-string}","warnings":[],"writers":[],"readers":[],
                 "impact":{"readers":0,"writers":0,"downstream":[]}}
                """);
    }

    @Test
    void looksBackAsFarAsTheWindowAsked() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders", FLOWS_NOW.minus(Duration.ofHours(2)));
        startServer();

        // when
        var flowsResp = send("GET", "/topics/orders/flows?window=24h");

        // then
        assertThatJson(flowsResp.body()).inPath("impact.writers").isEqualTo(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "6", "-1", "1.5", "abc", ""})
    void rejectsHopsOutsideOneToFive(String hops) throws Exception {
        // given
        startServer();

        // when
        var flowsResp = send("GET", "/topics/orders/flows?hops=" + hops);

        // then
        assertThat(flowsResp).hasStatusCode(400);
        assertThatJson(flowsResp.body()).inPath("error").isString().contains("hops");
    }

    @Test
    void rejectsAnUnknownWindow() throws Exception {
        // given
        startServer();

        // when
        var flowsResp = send("GET", "/topics/orders/flows?window=2h");

        // then
        assertThat(flowsResp).hasStatusCode(400);
        assertThatJson(flowsResp.body()).inPath("error").isString().contains("window");
    }

    @Test
    void leavesAStreamsReadersInternalTopicsOutOfTheDownstreamChain() throws Exception {
        // given
        var consumer = "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11-StreamThread-1-consumer";
        var producer = "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11-StreamThread-1-producer";
        flows.readsBy("billing", "billing", "orders", List.of(consumer));
        flows.writes("billing", "billing", "billing-totals-changelog", List.of(producer));
        flows.writes("billing", "billing", "invoices", List.of(producer));
        startServer();

        // when
        var flowsResp = send("GET", "/topics/orders/flows");

        // then
        assertThat(flowsResp).hasStatusCode(200);
        assertThat(flowsResp.body()).contains("topic:default:invoices").doesNotContain("topic:default:billing-totals-changelog");
    }

    @Test
    void showsTheWritersAndReadersOfAnInternalTopicWhenAskedAboutIt() throws Exception {
        // given
        var consumer = "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11-StreamThread-1-consumer";
        var producer = "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11-StreamThread-1-producer";
        flows.writes("billing", "billing", "billing-by-customer-repartition", List.of(producer));
        flows.readsBy("billing", "billing", "billing-by-customer-repartition", List.of(consumer));
        startServer();

        // when
        var flowsResp = send("GET", "/topics/billing-by-customer-repartition/flows");

        // then
        assertThat(flowsResp).hasStatusCode(200);
        assertThatJson(flowsResp.body()).inPath("writers[*].node.id").isEqualTo(List.of("app:default:billing:billing"));
        assertThatJson(flowsResp.body()).inPath("readers[*].node.id").isEqualTo(List.of("app:default:billing:billing"));
        assertThatJson(flowsResp.body()).inPath("impact.writers").isEqualTo(1);
        assertThatJson(flowsResp.body()).inPath("impact.readers").isEqualTo(1);
    }

    @Test
    void showsTheWritersAndReadersOfASystemTopicWhenAskedAboutIt() throws Exception {
        // given
        flows.writes("registry", "registry", "_schemas");
        flows.reads("registry", "registry", "_schemas", null);
        startServer();

        // when
        var flowsResp = send("GET", "/topics/_schemas/flows");

        // then
        assertThat(flowsResp).hasStatusCode(200);
        assertThatJson(flowsResp.body()).inPath("writers[*].node.id").isEqualTo(List.of("app:default:registry:registry"));
        assertThatJson(flowsResp.body()).inPath("readers[*].node.id").isEqualTo(List.of("app:default:registry:registry"));
    }

    @Test
    void leavesSystemTopicsOutOfTheDownstreamChainsOfAnotherTopic() throws Exception {
        // given
        flows.reads("billing", "billing", "orders", null);
        flows.writes("billing", "billing", "_schemas");
        flows.reads("registry", "registry", "_schemas", null);
        flows.writes("billing", "billing", "invoices");
        startServer();

        // when
        var flowsResp = send("GET", "/topics/orders/flows?hops=3");

        // then
        assertThat(flowsResp).hasStatusCode(200);
        assertThat(flowsResp.body()).contains("topic:default:invoices").doesNotContain("_schemas", "registry");
    }

    @Test
    void isNotFoundWhileTheModuleIsOff() throws Exception {
        // given
        repository = new FakeDynamicConfigRepository(io.jonasg.kawa.config.DynamicConfig.empty());
        startServer();

        // when
        var flowsResp = send("GET", "/topics/orders/flows");

        // then
        assertThat(flowsResp).hasStatusCode(404);
    }
}
