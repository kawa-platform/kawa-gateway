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

/// Slice tests for `get_application_flows`: real JSON-RPC requests to `POST /mcp` on a booted admin server, with the
/// flow graph filled through [FlowRecordMother]. Times are those of the mother: first seen 2026-12-14T12:00:00Z, last
/// seen 2026-12-15T11:59:00Z, the graph being read at 2026-12-15T12:00:00Z.
class GetApplicationFlowsMcpToolSliceTest extends McpSliceTestBase {

    private static final String TOOL = "get_application_flows";
    private static final String FIRST_SEEN = "2026-12-14T12:00:00Z";
    private static final String LAST_SEEN = "2026-12-15T11:59:00Z";
    private static final String NO_APPLICATION = "no application of that name was active in the window";

    private final FlowRecordMother flows = new FlowRecordMother(flowGraph);

    @BeforeEach
    void switchDataFlowsOn() {
        config = FlowRecordMother.withDataFlowsOn(config);
    }

    private String callFor(String args) throws Exception {
        return callToolWithArgs(TOOL, args).body();
    }

    @Test
    void advertisesGetApplicationFlowsAsReadOnlyWithItsSchemas() throws Exception {
        // given
        startServer();

        // when
        var toolsResp = rpc("tools/list", "{}");

        // then
        assertThat(toolsResp).hasStatusCode(200);
        var tool = "result.tools[?(@.name=='get_application_flows')]";
        assertThatJson(toolsResp.body()).inPath(tool + ".annotations.readOnlyHint")
                .withFailMessage(() -> "get_application_flows is not advertised read-only: " + toolsResp.body())
                .isEqualTo(json("[true]"));
        assertThatJson(toolsResp.body()).inPath(tool + ".annotations.destructiveHint").isEqualTo(json("[false]"));
        assertThatJson(toolsResp.body()).inPath(tool + ".description").isArray().singleElement().asString().isNotBlank();
        assertThatJson(toolsResp.body()).inPath(tool + ".inputSchema.required[*]").isArray().contains("application");
        assertThatJson(toolsResp.body()).inPath(tool + ".inputSchema.properties.principal").isArray().isNotEmpty();
        assertThatJson(toolsResp.body()).inPath(tool + ".inputSchema.properties.window").isArray().isNotEmpty();
        assertThatJson(toolsResp.body()).inPath(tool + ".outputSchema.required[*]").isArray()
                .withFailMessage(() -> "get_application_flows did not advertise its output schema: " + toolsResp.body())
                .contains("window", "warnings", "applications");
    }

    @Test
    void listsTheTopicsAnApplicationReadsAndWritesAndItsLineage() throws Exception {
        // given
        flows.reads("billing", "billing", "orders", "billing-group");
        flows.writes("billing", "billing", "invoices");
        flows.writes("checkout", "checkout-svc", "orders");
        startServer();

        // when
        var body = callFor("{\"application\":\"billing\"}");

        // then
        assertThatJson(body).inPath("result.isError").isEqualTo(false);
        assertThatJson(structuredContent(body)).isEqualTo(json("""
                {
                  "window": "7d",
                  "warnings": [],
                  "applications": [
                    {
                      "application": "billing",
                      "principal": "billing",
                      "reads": [{"topic": "orders", "group": "billing-group", "firstSeen": "%1$s", "lastSeen": "%2$s"}],
                      "writes": [{"topic": "invoices", "firstSeen": "%1$s", "lastSeen": "%2$s"}],
                      "lineage": [{"from": "orders", "to": "invoices", "basis": "inferred", "firstSeen": "%1$s", "lastSeen": "%2$s"}]
                    }
                  ]
                }""".formatted(FIRST_SEEN, LAST_SEEN)));
        assertThatJson(body).inPath("result.content[0].text").isString()
                .satisfies(text -> assertThatJson(text).isEqualTo(json(structuredContent(body))));
    }

    @Test
    void reportsLineageSeenInATransactionWithThatBasis() throws Exception {
        // given
        flows.reads("billing", "billing", "orders", "billing");
        flows.writes("billing", "billing", "invoices");
        flows.transaction("billing", "billing", "orders", "invoices");
        startServer();

        // when
        var body = callFor("{\"application\":\"billing\"}");

        // then
        assertThatJson(body).inPath("result.structuredContent.applications[0].lineage[*].basis")
                .isEqualTo(json("[\"transaction\"]"));
    }

    @Test
    void listsEachGroupAnApplicationReadsUnder() throws Exception {
        // given
        flows.reads("analytics", "analytics-svc", "orders", "live");
        flows.reads("analytics", "analytics-svc", "orders", "replay");
        startServer();

        // when
        var body = callFor("{\"application\":\"analytics-svc\"}");

        // then
        assertThatJson(body).when(Option.IGNORING_ARRAY_ORDER).inPath("result.structuredContent.applications[0].reads[*].group")
                .isEqualTo(json("[\"live\",\"replay\"]"));
    }

    @Test
    void namesVirtualTopicsAsTheApplicationUsesThemWithThePhysicalTopic() throws Exception {
        // given
        flows.readsVirtual("billing", "billing", "eu.orders", "orders");
        flows.writes("billing", "billing", "invoices");
        startServer();

        // when
        var body = callFor("{\"application\":\"billing\"}");

        // then
        assertThatJson(body).inPath("result.structuredContent.applications[0].reads").isEqualTo(json("""
                [{"topic": "eu.orders", "physicalTopic": "orders", "firstSeen": "%1$s", "lastSeen": "%2$s"}]"""
                .formatted(FIRST_SEEN, LAST_SEEN)));
        assertThatJson(body).inPath("result.structuredContent.applications[0].writes[0]").isEqualTo(json("""
                {"topic": "invoices", "firstSeen": "%1$s", "lastSeen": "%2$s"}""".formatted(FIRST_SEEN, LAST_SEEN)));
    }

    @Test
    void answersOneEntryPerPrincipalWhenTheNameExistsUnderSeveral() throws Exception {
        // given
        flows.writes("billing-eu", "billing", "invoices-eu");
        flows.writes("billing-us", "billing", "invoices-us");
        startServer();

        // when
        var all = callFor("{\"application\":\"billing\"}");
        var one = callFor("{\"application\":\"billing\",\"principal\":\"billing-us\"}");

        // then
        assertThatJson(all).when(Option.IGNORING_ARRAY_ORDER).inPath("result.structuredContent.applications[*].principal")
                .isEqualTo(json("[\"billing-eu\",\"billing-us\"]"));
        assertThatJson(all).inPath("result.structuredContent.applications[?(@.principal=='billing-eu')].writes[*].topic")
                .isEqualTo(json("[\"invoices-eu\"]"));
        assertThatJson(one).inPath("result.structuredContent.applications[*].principal").isEqualTo(json("[\"billing-us\"]"));
        assertThatJson(one).inPath("result.structuredContent.applications[0].writes[*].topic")
                .isEqualTo(json("[\"invoices-us\"]"));
    }

    @Test
    void answersAnUnnamedClientByThatNameAndItsPrincipal() throws Exception {
        // given
        flows.writes("batch", null, "orders");
        startServer();

        // when
        var body = callFor("{\"application\":\"unnamed client\",\"principal\":\"batch\"}");

        // then
        assertThatJson(body).inPath("result.isError").isEqualTo(false);
        assertThatJson(body).inPath("result.structuredContent.applications[0].application").isString().isEqualTo("unnamed client");
        assertThatJson(body).inPath("result.structuredContent.applications[0].principal").isString().isEqualTo("batch");
        assertThatJson(body).inPath("result.structuredContent.applications[0].writes[*].topic").isEqualTo(json("[\"orders\"]"));
    }

    @Test
    void answersAToolErrorForAnApplicationNotActiveInTheWindow() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        startServer();

        // when
        var body = callFor("{\"application\":\"nobody\"}");

        // then
        assertThatJson(body).inPath("result.isError").isEqualTo(true);
        assertThatJson(body).inPath("result.content[0].text").isEqualTo(NO_APPLICATION);
    }

    @Test
    void answersAToolErrorWhenNoApplicationOfThatNameHasThatPrincipal() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        startServer();

        // when
        var body = callFor("{\"application\":\"checkout-svc\",\"principal\":\"someone-else\"}");

        // then
        assertThatJson(body).inPath("result.isError").isEqualTo(true);
        assertThatJson(body).inPath("result.content[0].text").isEqualTo(NO_APPLICATION);
    }

    @Test
    void looksBackAsFarAsTheWindowAsked() throws Exception {
        // given: written two hours ago
        flows.writes("checkout", "checkout-svc", "orders", FLOWS_NOW.minus(Duration.ofHours(2)));
        startServer();

        // when
        var within = callFor("{\"application\":\"checkout-svc\",\"window\":\"24h\"}");
        var outside = callFor("{\"application\":\"checkout-svc\",\"window\":\"1h\"}");

        // then
        assertThatJson(within).inPath("result.structuredContent.window").isString().isEqualTo("24h");
        assertThatJson(within).inPath("result.structuredContent.applications").isArray().hasSize(1);
        assertThatJson(outside).inPath("result.isError").isEqualTo(true);
        assertThatJson(outside).inPath("result.content[0].text").isEqualTo(NO_APPLICATION);
    }

    @Test
    void answersAToolErrorNamingTheAllowedWindows() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        startServer();

        // when
        var body = callFor("{\"application\":\"checkout-svc\",\"window\":\"2h\"}");

        // then
        assertThatJson(body).inPath("result.isError").isEqualTo(true);
        assertThatJson(body).inPath("result.content[0].text").asString().contains("15m", "1h", "24h", "7d", "30d");
    }

    @Test
    void answersAToolErrorWhenTheApplicationIsMissing() throws Exception {
        // given
        startServer();

        // when
        var body = callFor("{}");

        // then
        assertThatJson(body).inPath("result.isError").isEqualTo(true);
        assertThatJson(body).inPath("result.content[0].text").asString().contains("application");
    }

    @Test
    void answersAToolErrorWhileTheDataFlowsModuleIsOff() throws Exception {
        // given
        config = config.upsertModule(new ModuleConfig(ModuleId.DATA_FLOWS, false));
        flows.writes("checkout", "checkout-svc", "orders");
        startServer();

        // when
        var body = callFor("{\"application\":\"checkout-svc\"}");

        // then
        assertThatJson(body).inPath("result.isError").isEqualTo(true);
        assertThatJson(body).inPath("result.content[0].text").asString().containsIgnoringCase("data flows is off");
    }

    @Test
    void foldsKafkaStreamsInternalTopicsIntoTheApplication() throws Exception {
        // given
        var consumer = "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11-StreamThread-1-consumer";
        var producer = "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11-StreamThread-1-producer";
        flows.readsBy("billing", "billing", "orders", List.of(consumer));
        flows.writes("billing", "billing", "billing-totals-changelog", List.of(producer));
        flows.writes("billing", "billing", "invoices", List.of(producer));
        startServer();

        // when
        var body = callFor("{\"application\":\"billing\"}");

        // then
        assertThatJson(body).inPath("result.isError").isEqualTo(false);
        assertThat(body).doesNotContain("billing-totals-changelog");
        assertThatJson(body).inPath("result.structuredContent.applications[0].writes[*].topic").isEqualTo(json("[\"invoices\"]"));
    }

    @Test
    void leavesSystemTopicsOut() throws Exception {
        // given
        flows.writes("checkout", "checkout-svc", "orders");
        flows.reads("checkout", "checkout-svc", "__consumer_offsets", null);
        flows.writes("registry", "registry", "_schemas");
        startServer();

        // when
        var checkout = callFor("{\"application\":\"checkout-svc\"}");
        var registry = callFor("{\"application\":\"registry\"}");

        // then
        assertThat(checkout).doesNotContain("__consumer_offsets");
        assertThatJson(registry).inPath("result.isError").isEqualTo(true);
        assertThatJson(registry).inPath("result.content[0].text").isEqualTo(NO_APPLICATION);
    }
}
