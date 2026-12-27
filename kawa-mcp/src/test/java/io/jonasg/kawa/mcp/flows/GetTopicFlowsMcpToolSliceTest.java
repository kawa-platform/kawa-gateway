package io.jonasg.kawa.mcp.flows;

import io.jonasg.kawa.config.ModuleConfig;
import io.jonasg.kawa.config.ModuleId;
import io.jonasg.kawa.mcp.FlowRecordMother;
import io.jonasg.kawa.mcp.McpSliceTestBase;
import net.javacrumbs.jsonunit.core.Option;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static net.javacrumbs.jsonunit.assertj.JsonAssertions.assertThatJson;
import static net.javacrumbs.jsonunit.assertj.JsonAssertions.json;

/// Slice tests for `get_topic_flows`: real JSON-RPC requests to `POST /mcp` on a booted admin server, with the flow
/// graph filled through [FlowRecordMother]. Times are those of the mother: first seen 2026-12-14T12:00:00Z, last
/// seen 2026-12-15T11:59:00Z, the graph being read at 2026-12-15T12:00:00Z.
class GetTopicFlowsMcpToolSliceTest extends McpSliceTestBase {

    private static final String TOOL = "get_topic_flows";
    private static final String FIRST_SEEN = "2026-12-14T12:00:00Z";
    private static final String LAST_SEEN = "2026-12-15T11:59:00Z";

    private final FlowRecordMother flows = new FlowRecordMother(flowGraph);

    @BeforeEach
    void switchDataFlowsOn() {
        config = FlowRecordMother.withDataFlowsOn(config);
    }

    private String callFor(String args) throws Exception {
        return callToolWithArgs(TOOL, args).body();
    }

    @Test
    void advertisesGetTopicFlowsAsReadOnlyWithItsSchemas() throws Exception {
        // given
        startServer();

        // when
        var toolsResp = rpc("tools/list", "{}");

        // then
        assertThat(toolsResp).hasStatusCode(200);
        var tool = "result.tools[?(@.name=='get_topic_flows')]";
        assertThatJson(toolsResp.body()).inPath(tool + ".annotations.readOnlyHint")
                .withFailMessage(() -> "get_topic_flows is not advertised read-only: " + toolsResp.body())
                .isEqualTo(json("[true]"));
        assertThatJson(toolsResp.body()).inPath(tool + ".annotations.destructiveHint").isEqualTo(json("[false]"));
        assertThatJson(toolsResp.body()).inPath(tool + ".description").isArray().singleElement().asString().isNotBlank();
        assertThatJson(toolsResp.body()).inPath(tool + ".inputSchema.required[*]").isArray().contains("topicName");
        assertThatJson(toolsResp.body()).inPath(tool + ".inputSchema.properties.window").isArray().isNotEmpty();
        assertThatJson(toolsResp.body()).inPath(tool + ".outputSchema.required[*]").isArray()
                .withFailMessage(() -> "get_topic_flows did not advertise its output schema: " + toolsResp.body())
                .contains("topic", "window", "warnings", "writers", "readers", "lineageIn", "lineageOut", "downstream");
    }

    @Test
    void listsWhoWritesAndReadsATopicWithTheirGroups() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        flows.reads("billing", "billing", "orders", "billing-group");
        flows.reads("analytics", "analytics-svc", "orders", null);
        startServer();

        // when
        var body = callFor("{\"topicName\":\"orders\"}");

        // then
        assertThatJson(body).inPath("result.isError").isEqualTo(false);
        assertThatJson(structuredContent(body)).when(Option.IGNORING_ARRAY_ORDER).isEqualTo(json("""
                {
                  "topic": "orders",
                  "window": "7d",
                  "warnings": [],
                  "writers": [
                    {"application": "checkout-svc", "principal": "checkout", "topic": "orders",
                     "firstSeen": "%1$s", "lastSeen": "%2$s"}
                  ],
                  "readers": [
                    {"application": "billing", "principal": "billing", "topic": "orders", "group": "billing-group",
                     "firstSeen": "%1$s", "lastSeen": "%2$s"},
                    {"application": "analytics-svc", "principal": "analytics", "topic": "orders",
                     "firstSeen": "%1$s", "lastSeen": "%2$s"}
                  ],
                  "lineageIn": [],
                  "lineageOut": [],
                  "downstream": []
                }""".formatted(FIRST_SEEN, LAST_SEEN)));
    }

    @Test
    void answersTheSameJsonAsTextAndAsStructuredContent() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        startServer();

        // when
        var body = callFor("{\"topicName\":\"orders\"}");

        // then
        assertThatJson(body).inPath("result.content[0].text").isString()
                .satisfies(text -> assertThatJson(text).isEqualTo(json(structuredContent(body))));
    }

    @Test
    void listsAReaderPerGroupWhenAnApplicationReadsUnderTwo() throws Exception {
        // given
        flows.reads("analytics", "analytics-svc", "orders", "live");
        flows.reads("analytics", "analytics-svc", "orders", "replay");
        startServer();

        // when
        var body = callFor("{\"topicName\":\"orders\"}");

        // then
        assertThatJson(body).when(Option.IGNORING_ARRAY_ORDER).inPath("result.structuredContent.readers[*].group")
                .isEqualTo(json("[\"live\",\"replay\"]"));
    }

    @Test
    void namesTheDownstreamChainsByApplicationAndTopic() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        flows.reads("billing", "billing", "orders", "billing");
        flows.writes("billing", "billing", "invoices");
        flows.reads("email", "email-svc", "invoices", "email");
        startServer();

        // when
        var body = callFor("{\"topicName\":\"orders\"}");

        // then
        assertThatJson(body).inPath("result.structuredContent.downstream")
                .isEqualTo(json("[[\"billing\",\"invoices\",\"email-svc\"]]"));
    }

    @Test
    void namesVirtualTopicsAsClientsUseThemWithThePhysicalTopic() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        flows.writesVirtual("legacy", "legacy-job", "eu.orders", "orders");
        flows.readsVirtual("billing", "billing", "eu.orders", "orders");
        startServer();

        // when
        var body = callFor("{\"topicName\":\"orders\"}");

        // then
        assertThatJson(structuredContent(body)).when(Option.IGNORING_ARRAY_ORDER).inPath("writers")
                .isEqualTo(json("""
                        [
                          {"application": "checkout-svc", "principal": "checkout", "topic": "orders",
                           "firstSeen": "%1$s", "lastSeen": "%2$s"},
                          {"application": "legacy-job", "principal": "legacy", "topic": "eu.orders", "physicalTopic": "orders",
                           "firstSeen": "%1$s", "lastSeen": "%2$s"}
                        ]""".formatted(FIRST_SEEN, LAST_SEEN)));
        assertThatJson(structuredContent(body)).inPath("readers")
                .isEqualTo(json("""
                        [{"application": "billing", "principal": "billing", "topic": "eu.orders", "physicalTopic": "orders",
                          "firstSeen": "%1$s", "lastSeen": "%2$s"}]""".formatted(FIRST_SEEN, LAST_SEEN)));
    }

    @Test
    void namesAClientWithoutAClientIdAnUnnamedClientWithItsPrincipal() throws Exception {
        // given
        flows.writes("batch", null, "orders");
        startServer();

        // when
        var body = callFor("{\"topicName\":\"orders\"}");

        // then
        assertThatJson(body).inPath("result.structuredContent.writers[0].application").isString().isEqualTo("unnamed client");
        assertThatJson(body).inPath("result.structuredContent.writers[0].principal").isString().isEqualTo("batch");
    }

    @Test
    void listsTheDirectLineageInAndOutWithItsBasis() throws Exception {
        // given: a transaction shows orders -> invoices; enricher reads raw and writes orders, so raw -> orders is inferred
        flows.reads("enricher", "enricher", "raw", "enricher");
        flows.writes("enricher", "enricher", "orders");
        flows.reads("billing", "billing", "orders", "billing");
        flows.writes("billing", "billing", "invoices");
        flows.transaction("billing", "billing", "orders", "invoices");
        startServer();

        // when
        var body = callFor("{\"topicName\":\"orders\"}");

        // then
        assertThatJson(structuredContent(body)).inPath("lineageIn").isEqualTo(json("""
                [{"topic": "raw", "application": "enricher", "basis": "inferred"}]"""));
        assertThatJson(structuredContent(body)).inPath("lineageOut").isEqualTo(json("""
                [{"topic": "invoices", "application": "billing", "basis": "transaction"}]"""));
    }

    @Test
    void looksBackOverTheDefaultWindowOfSevenDays() throws Exception {
        // given: written three days ago
        flows.writes("checkout", "checkout-svc", "orders", FLOWS_NOW.minus(Duration.ofDays(3)));
        startServer();

        // when
        var body = callFor("{\"topicName\":\"orders\"}");

        // then
        assertThatJson(body).inPath("result.structuredContent.window").isString().isEqualTo("7d");
        assertThatJson(body).inPath("result.structuredContent.writers[*].application").isEqualTo(json("[\"checkout-svc\"]"));
    }

    @Test
    void looksBackAsFarAsTheWindowAsked() throws Exception {
        // given: written two hours ago
        flows.writes("checkout", "checkout-svc", "orders", FLOWS_NOW.minus(Duration.ofHours(2)));
        startServer();

        // when
        var within = callFor("{\"topicName\":\"orders\",\"window\":\"24h\"}");
        var outside = callFor("{\"topicName\":\"orders\",\"window\":\"1h\"}");

        // then
        assertThatJson(within).inPath("result.structuredContent.window").isString().isEqualTo("24h");
        assertThatJson(within).inPath("result.structuredContent.writers").isArray().hasSize(1);
        assertThatJson(outside).inPath("result.isError").isEqualTo(true);
        assertThatJson(outside).inPath("result.content[0].text").asString().contains("no flows in the window");
    }

    @Test
    void answersAToolErrorNamingTheAllowedWindows() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        startServer();

        // when
        var body = callFor("{\"topicName\":\"orders\",\"window\":\"2h\"}");

        // then
        assertThatJson(body).inPath("result.isError").isEqualTo(true);
        assertThatJson(body).inPath("result.content[0].text").asString()
                .contains("15m", "1h", "24h", "7d", "30d");
    }

    @Test
    void answersAToolErrorForATopicWithoutFlowsInTheWindow() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        startServer();

        // when
        var body = callFor("{\"topicName\":\"unknown\"}");

        // then
        assertThatJson(body).inPath("result.isError").isEqualTo(true);
        assertThatJson(body).inPath("result.content[0].text").asString().contains("no flows in the window");
    }

    @Test
    void answersAToolErrorWhenTheTopicNameIsMissing() throws Exception {
        // given
        startServer();

        // when
        var body = callFor("{}");

        // then
        assertThatJson(body).inPath("result.isError").isEqualTo(true);
        assertThatJson(body).inPath("result.content[0].text").asString().contains("topicName");
    }

    @Test
    void answersAToolErrorWhileTheDataFlowsModuleIsOff() throws Exception {
        // given
        config = config.upsertModule(new ModuleConfig(ModuleId.DATA_FLOWS, false));
        flows.writes("checkout", "checkout-svc", "orders");
        startServer();

        // when
        var body = callFor("{\"topicName\":\"orders\"}");

        // then
        assertThatJson(body).inPath("result.isError").isEqualTo(true);
        assertThatJson(body).inPath("result.content[0].text").asString().containsIgnoringCase("data flows is off");
    }

    @Test
    void foldsKafkaStreamsInternalTopicsOutOfTheDownstreamChains() throws Exception {
        // given
        var consumer = "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11-StreamThread-1-consumer";
        var producer = "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11-StreamThread-1-producer";
        flows.readsBy("billing", "billing", "orders", List.of(consumer));
        flows.writes("billing", "billing", "billing-totals-changelog", List.of(producer));
        flows.writes("billing", "billing", "invoices", List.of(producer));
        startServer();

        // when
        var body = callFor("{\"topicName\":\"orders\"}");

        // then
        assertThatJson(body).inPath("result.isError").isEqualTo(false);
        assertThat(body).doesNotContain("billing-totals-changelog");
        assertThatJson(body).inPath("result.structuredContent.downstream").isEqualTo(json("[[\"billing\",\"invoices\"]]"));
    }

    @Test
    void stillAnswersWhenAskedDirectlyAboutAnInternalTopic() throws Exception {
        // given
        var producer = "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11-StreamThread-1-producer";
        flows.writes("billing", "billing", "billing-totals-changelog", List.of(producer));
        startServer();

        // when
        var body = callFor("{\"topicName\":\"billing-totals-changelog\"}");

        // then
        assertThatJson(body).inPath("result.isError").isEqualTo(false);
        assertThatJson(body).inPath("result.structuredContent.writers[*].application").isEqualTo(json("[\"billing\"]"));
    }

    @Test
    void stillAnswersWhenAskedDirectlyAboutASystemTopicAndHidesItOtherwise() throws Exception {
        // given
        flows.writes("registry", "registry", "_schemas");
        flows.writes("checkout", "checkout-svc", "orders");
        startServer();

        // when
        var asked = callFor("{\"topicName\":\"_schemas\"}");
        var other = callFor("{\"topicName\":\"orders\"}");

        // then
        assertThatJson(asked).inPath("result.isError").isEqualTo(false);
        assertThatJson(asked).inPath("result.structuredContent.writers[*].application").isEqualTo(json("[\"registry\"]"));
        assertThat(other).doesNotContain("_schemas", "registry");
    }
}
