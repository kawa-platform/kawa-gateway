package io.jonasg.kawa.http.flows;

import io.jonasg.kawa.http.AdminHttpSliceTestBase;
import io.jonasg.kawa.http.FakeDynamicConfigRepository;
import io.jonasg.kawa.http.FlowRecordMother;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static net.javacrumbs.jsonunit.assertj.JsonAssertions.assertThatJson;
import static net.javacrumbs.jsonunit.core.Option.IGNORING_ARRAY_ORDER;

/// Slice tests for [GetFlowSummaryHandler].
class GetFlowSummarySliceTest extends AdminHttpSliceTestBase {

    private final FlowRecordMother flows = new FlowRecordMother(flowGraph);

    @BeforeEach
    void switchDataFlowsOn() {
        repository = new FakeDynamicConfigRepository(FlowRecordMother.dataFlowsOn());
    }

    @Test
    void carriesNoRecentFlows() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        flows.reads("billing", "billing", "orders", null);
        startServer();

        // when
        var summaryResp = send("GET", "/flows/summary");

        // then
        assertThat(summaryResp).hasStatusCode(200);
        assertThatJson(summaryResp.body()).inPath("window").isString().isEqualTo("1h");
        assertThatJson(summaryResp.body()).inPath("generatedAt").isString();
        assertThatJson(summaryResp.body()).isObject().doesNotContainKey("recentFlows");
    }

    @Test
    void summarizesOnlyTheVirtualClusterAskedFor() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        flows.writesIn("emea", "shipping", "shipping", "parcels");
        startServer();

        // when
        var summaryResp = send("GET", "/flows/summary?cluster=emea");

        // then
        assertThat(summaryResp).hasStatusCode(200);
        assertThatJson(summaryResp.body()).inPath("topicsWithoutReader").isEqualTo(List.of("topic:emea:parcels"));
    }

    @Test
    void carriesNoUnidentifiedClients() throws Exception {
        // given
        flows.writes("batch", null, "orders");
        startServer();

        // when
        var summaryResp = send("GET", "/flows/summary");

        // then
        assertThat(summaryResp).hasStatusCode(200);
        assertThatJson(summaryResp.body()).isObject().doesNotContainKey("unidentifiedClients");
    }

    @Test
    void listsTheTopicsWithoutAReaderOrAWriterInTheWindow() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        flows.reads("billing", "billing", "orders", null);
        flows.writes("checkout", "checkout-svc", "unread");
        flows.reads("billing", "billing", "unwritten", null);
        flows.writes("legacy", "legacy-job", "unwritten", FLOWS_NOW.minus(Duration.ofHours(2)));
        startServer();

        // when
        var summaryResp = send("GET", "/flows/summary?window=1h");

        // then
        assertThatJson(summaryResp.body()).when(IGNORING_ARRAY_ORDER).inPath("topicsWithoutReader")
                .isEqualTo(List.of("topic:default:unread"));
        assertThatJson(summaryResp.body()).when(IGNORING_ARRAY_ORDER).inPath("topicsWithoutWriter")
                .isEqualTo(List.of("topic:default:unwritten"));
    }

    @Test
    void countsAReadOrWriteThroughAVirtualTopicForItsPhysicalTopic() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        flows.readsVirtual("audit", "audit", "eu.orders", "orders");
        flows.writesVirtual("billing", "billing", "eu.payments", "payments");
        flows.reads("ledger", "ledger", "payments", null);
        startServer();

        // when
        var summaryResp = send("GET", "/flows/summary");

        // then
        assertThat(summaryResp).hasStatusCode(200);
        assertThatJson(summaryResp.body()).inPath("topicsWithoutReader").isArray().doesNotContain("topic:default:orders");
        assertThatJson(summaryResp.body()).inPath("topicsWithoutWriter").isArray().doesNotContain("topic:default:payments");
    }

    @Test
    void leavesSystemTopicsOutOfEveryList() throws Exception {
        // given
        flows.writes("batch", null, "_schemas");
        flows.writes("registry", "registry", "__registry");
        flows.reads("registry", "registry", "connect-offsets", null);
        startServer();

        // when
        var summaryResp = send("GET", "/flows/summary");

        // then
        assertThat(summaryResp).hasStatusCode(200);
        for (var list : List.of("topicsWithoutReader", "topicsWithoutWriter")) {
            assertThatJson(summaryResp.body()).inPath(list).isArray().isEmpty();
        }
    }

    @Test
    void doesNotListAVirtualTopicWithoutAWriterWhenItsPhysicalTopicHasOne() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        flows.readsVirtual("audit", "audit", "eu.orders", "orders");
        startServer();

        // when
        var summaryResp = send("GET", "/flows/summary");

        // then
        assertThatJson(summaryResp.body()).inPath("topicsWithoutWriter").isArray().isEmpty();
        assertThatJson(summaryResp.body()).inPath("topicsWithoutReader").isArray().isEmpty();
    }

    @Test
    void doesNotListAVirtualTopicWithoutAReaderWhenItsPhysicalTopicHasOne() throws Exception {
        // given
        flows.writesVirtual("billing", "billing", "eu.payments", "payments");
        flows.reads("ledger", "ledger", "payments", null);
        startServer();

        // when
        var summaryResp = send("GET", "/flows/summary");

        // then
        assertThatJson(summaryResp.body()).inPath("topicsWithoutReader").isArray().isEmpty();
        assertThatJson(summaryResp.body()).inPath("topicsWithoutWriter").isArray().isEmpty();
    }

    @Test
    void returnsEmptyListsWithoutFlows() throws Exception {
        // given
        startServer();

        // when
        var summaryResp = send("GET", "/flows/summary?window=7d");

        // then
        assertThatJson(summaryResp.body()).isEqualTo("""
                {"window":"7d","generatedAt":"${json-unit.any-string}","warnings":[],
                 "topicsWithoutReader":[],"topicsWithoutWriter":[]}
                """);
    }

    @Test
    void warnsThatEdgesWereDropped() throws Exception {
        // given
        for (int i = 0; i <= 50_000; i++) {
            flows.writes("checkout", "checkout-svc", "topic-" + i);
        }
        startServer();

        // when
        var summaryResp = send("GET", "/flows/summary");

        // then
        assertThatJson(summaryResp.body()).inPath("warnings").isArray().singleElement().asString().contains("dropped");
    }

    @Test
    void rejectsAnUnknownWindow() throws Exception {
        // given
        startServer();

        // when
        var summaryResp = send("GET", "/flows/summary?window=2h");

        // then
        assertThat(summaryResp).hasStatusCode(400);
        assertThatJson(summaryResp.body()).inPath("error").isString().contains("window");
    }

    @Test
    void isNotFoundWhileTheModuleIsOff() throws Exception {
        // given
        repository = new FakeDynamicConfigRepository(io.jonasg.kawa.config.DynamicConfig.empty());
        startServer();

        // when
        var summaryResp = send("GET", "/flows/summary");

        // then
        assertThat(summaryResp).hasStatusCode(404);
    }
}
