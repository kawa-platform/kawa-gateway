package io.jonasg.kawa.http.flows;

import io.jonasg.kawa.http.AdminHttpSliceTestBase;
import io.jonasg.kawa.http.FakeDynamicConfigRepository;
import io.jonasg.kawa.http.FlowRecordMother;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.util.List;
import java.util.stream.IntStream;
import java.util.Map;
import java.util.stream.Collectors;
import tools.jackson.databind.JsonNode;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static net.javacrumbs.jsonunit.assertj.JsonAssertions.assertThatJson;
import static net.javacrumbs.jsonunit.assertj.JsonAssertions.json;
import static net.javacrumbs.jsonunit.core.Option.IGNORING_ARRAY_ORDER;

/// Slice tests for [GetFlowGraphHandler].
class GetFlowGraphSliceTest extends AdminHttpSliceTestBase {

    private final FlowRecordMother flows = new FlowRecordMother(flowGraph);

    @BeforeEach
    void switchDataFlowsOn() {
        repository = new FakeDynamicConfigRepository(FlowRecordMother.dataFlowsOn());
    }

    @Test
    void returnsTheNodesAndEdgesOfTheLastHour() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        flows.reads("analytics", "analytics-svc", "orders", "analytics");
        startServer();

        // when
        var graphResp = send("GET", "/flows/graph");

        // then
        assertThat(graphResp).hasStatusCode(200);
        assertThatJson(graphResp.body()).when(IGNORING_ARRAY_ORDER).isEqualTo("""
                {
                  "window": "1h",
                  "generatedAt": "${json-unit.any-string}",
                  "warnings": [],
                  "nodes": [
                    {"id":"app:default:checkout:checkout-svc","kind":"application","label":"checkout-svc","virtualCluster":"default",
                     "unidentified":false,"identities":[{"principal":"checkout","clientId":"checkout-svc-1"}]},
                    {"id":"app:default:analytics:analytics-svc","kind":"application","label":"analytics-svc","virtualCluster":"default",
                     "unidentified":false,"identities":[{"principal":"analytics","clientId":"analytics-svc-1"}]},
                    {"id":"topic:default:orders","kind":"topic","label":"orders","virtualCluster":"default","virtual":false}
                  ],
                  "edges": [
                    {"from":"app:default:checkout:checkout-svc","to":"topic:default:orders","kind":"writes",
                     "firstSeen":"2026-12-14T12:00:00Z","lastSeen":"2026-12-15T11:59:00Z"},
                    {"from":"topic:default:orders","to":"app:default:analytics:analytics-svc","kind":"reads",
                     "firstSeen":"2026-12-14T12:00:00Z","lastSeen":"2026-12-15T11:59:00Z","group":"analytics"}
                  ]
                }
                """);
    }

    @Test
    void returnsTransactionalAndInferredLineageWithTheApplicationBehindIt() throws Exception {
        // given
        flows.reads("billing", "billing", "orders", null);
        flows.writes("billing", "billing", "invoices");
        flows.writes("billing", "billing", "audit");
        flows.transaction("billing", "billing", "orders", "invoices");
        startServer();

        // when
        var graphResp = send("GET", "/flows/graph");

        // then
        assertThatJson(graphResp.body()).inPath("edges").isArray().hasSize(5).contains(
                json("""
                        {"from":"topic:default:orders","to":"topic:default:invoices","kind":"lineage",
                         "firstSeen":"2026-12-14T12:00:00Z","lastSeen":"2026-12-15T11:59:00Z","basis":"transaction",
                         "via":"app:default:billing:billing"}
                        """),
                json("""
                        {"from":"topic:default:orders","to":"topic:default:audit","kind":"lineage",
                         "firstSeen":"2026-12-14T12:00:00Z","lastSeen":"2026-12-15T11:59:00Z","basis":"inferred",
                         "via":"app:default:billing:billing"}
                        """));
    }

    @Test
    void returnsAVirtualTopicWithItsPhysicalTopicAndAnUnidentifiedApplication() throws Exception {
        // given
        flows.readsVirtual("audit", "audit", "eu.orders", "orders");
        flows.writes("batch", null, "orders");
        startServer();

        // when
        var graphResp = send("GET", "/flows/graph");

        // then
        assertThatJson(graphResp.body()).when(IGNORING_ARRAY_ORDER).inPath("nodes").isEqualTo("""
                [
                  {"id":"topic:default:eu.orders","kind":"topic","label":"eu.orders","virtualCluster":"default","virtual":true,
                   "physical":"topic:default:orders"},
                  {"id":"topic:default:orders","kind":"topic","label":"orders","virtualCluster":"default","virtual":false},
                  {"id":"app:default:audit:audit","kind":"application","label":"audit","virtualCluster":"default","unidentified":false,
                   "identities":[{"principal":"audit","clientId":"audit-1"}]},
                  {"id":"unidentified:default:batch","kind":"application","label":"batch","virtualCluster":"default","unidentified":true,
                   "identities":[{"principal":"batch","clientId":"rdkafka"}]}
                ]
                """);
    }

    @Test
    void listsAtMostTenClientIdsOfAnApplication() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders", IntStream.range(0, 10).mapToObj(i -> "pod-" + i).toList());
        flows.writes("checkout", "checkout-svc", "payments", IntStream.range(5, 15).mapToObj(i -> "pod-" + i).toList());
        startServer();

        // when
        var graphResp = send("GET", "/flows/graph");

        // then
        var clientIds = JsonMapper.builder().build().readTree(graphResp.body()).get("nodes").valueStream()
                .filter(node -> node.has("identities"))
                .flatMap(node -> node.get("identities").valueStream())
                .map(identity -> identity.get("clientId").asString())
                .toList();
        assertThat(clientIds).hasSize(10).doesNotHaveDuplicates();
    }

    @Test
    void listsOnlyTheClientIdsOfTheEdgesItReturns() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders", List.of("pod-current"));
        flows.writes("checkout", "checkout-svc", "refunds", List.of("pod-too-old"), FLOWS_NOW.minus(Duration.ofHours(2)));
        startServer();

        // when
        var graphResp = send("GET", "/flows/graph?window=1h");

        // then
        assertThat(graphResp.body()).contains("pod-current").doesNotContain("pod-too-old");
    }

    @ParameterizedTest
    @CsvSource({"15m, PT14M, PT16M", "1h, PT59M, PT61M", "24h, PT23H, PT25H", "7d, P6D, P8D", "30d, P29D, P31D"})
    void returnsOnlyWhatWasSeenWithinTheWindow(String window, Duration inside, Duration outside) throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "recent", FLOWS_NOW.minus(inside));
        flows.writes("checkout", "checkout-svc", "old", FLOWS_NOW.minus(outside));
        startServer();

        // when
        var graphResp = send("GET", "/flows/graph?window=" + window);

        // then
        assertThat(graphResp).hasStatusCode(200);
        assertThatJson(graphResp.body()).inPath("window").isString().isEqualTo(window);
        assertThatJson(graphResp.body()).inPath("edges[*].to").isEqualTo(List.of("topic:default:recent"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"2h", "1d", "15M", "abc", ""})
    void rejectsAnUnknownWindow(String window) throws Exception {
        // given
        startServer();

        // when
        var graphResp = send("GET", "/flows/graph?window=" + window);

        // then
        assertThat(graphResp).hasStatusCode(400);
        assertThatJson(graphResp.body()).inPath("error").isString().contains("window");
    }

    @Test
    void returnsOnlyTheVirtualClusterAskedFor() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        flows.writesIn("emea", "shipping", "shipping", "parcels");
        startServer();

        // when
        var graphResp = send("GET", "/flows/graph?cluster=emea");

        // then
        assertThatJson(graphResp.body()).inPath("edges[*].to").isEqualTo(List.of("topic:emea:parcels"));
        assertThatJson(graphResp.body()).inPath("nodes").isArray().hasSize(2);
    }

    @Test
    void returnsNothingForAVirtualClusterWithoutFlows() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        startServer();

        // when
        var graphResp = send("GET", "/flows/graph?cluster=emea");

        // then
        assertThatJson(graphResp.body()).inPath("nodes").isArray().isEmpty();
        assertThatJson(graphResp.body()).inPath("edges").isArray().isEmpty();
    }

    @Test
    void warnsThatEdgesWereDropped() throws Exception {
        // given
        for (int i = 0; i <= 50_000; i++) {
            flows.writes("checkout", "checkout-svc", "topic-" + i);
        }
        startServer();

        // when
        var graphResp = send("GET", "/flows/graph?cluster=emea");

        // then
        assertThatJson(graphResp.body()).inPath("warnings").isArray().singleElement().asString().contains("dropped");
    }

    @Test
    void foldsInternalTopicsIntoTheirStreamsApplication() throws Exception {
        // given
        streamsAndConnectFlows();
        startServer();

        // when
        var graphResp = send("GET", "/flows/graph");

        // then
        assertThat(graphResp).hasStatusCode(200);
        var nodes = nodes(graphResp.body());
        assertThat(nodes).containsOnlyKeys("app:default:billing:billing", "app:default:connect:orders-sink",
                "topic:default:orders", "topic:default:invoices");
    }

    private void streamsAndConnectFlows() {
        var consumer = "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11-StreamThread-1-consumer";
        var producer = "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11-StreamThread-1-producer";
        flows.readsBy("billing", "billing", "orders", List.of(consumer));
        flows.writes("billing", "billing", "billing-by-customer-repartition", List.of(producer));
        flows.readsBy("billing", "billing", "billing-by-customer-repartition", List.of(consumer));
        flows.writes("billing", "billing", "billing-totals-changelog", List.of(producer));
        flows.writes("billing", "billing", "invoices", List.of(producer));
        flows.readsBy("connect", "orders-sink", "orders", List.of("connector-consumer-orders-sink-0"));
    }

    private static Map<String, JsonNode> nodes(String graph) {
        return JsonMapper.builder().build().readTree(graph).get("nodes").valueStream()
                .collect(Collectors.toMap(node -> node.get("id").asString(), node -> node));
    }

    @Test
    void leavesSystemTopicsOut() throws Exception {
        // given
        systemTopicFlows();
        startServer();

        // when
        var graphResp = send("GET", "/flows/graph");

        // then
        assertThat(graphResp).hasStatusCode(200);
        assertThat(graphResp.body()).contains("topic:default:orders")
                .doesNotContain("__consumer_offsets", "_schemas", "app:default:registry:registry");
    }

    private void systemTopicFlows() {
        flows.writes("checkout", "checkout-svc", "orders");
        flows.reads("checkout", "checkout-svc", "__consumer_offsets", null);
        flows.writes("registry", "registry", "_schemas");
    }

    @Test
    void isNotFoundWhileTheModuleIsOff() throws Exception {
        // given
        repository = new FakeDynamicConfigRepository(io.jonasg.kawa.config.DynamicConfig.empty());
        startServer();

        // when
        var graphResp = send("GET", "/flows/graph");

        // then
        assertThat(graphResp).hasStatusCode(404);
    }

    @Test
    void isServedOnceTheModuleIsSwitchedOn() throws Exception {
        // given
        repository = new FakeDynamicConfigRepository(io.jonasg.kawa.config.DynamicConfig.empty());
        startServer();

        // when
        send("PUT", "/modules/data-flows", """
                {"enabled":true}
                """);
        var graphResp = send("GET", "/flows/graph");

        // then
        assertThat(graphResp).hasStatusCode(200);
    }
}
