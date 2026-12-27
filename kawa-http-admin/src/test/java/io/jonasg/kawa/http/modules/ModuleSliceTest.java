package io.jonasg.kawa.http.modules;

import io.jonasg.kawa.config.DynamicConfig;
import io.jonasg.kawa.config.ModuleConfig;
import io.jonasg.kawa.config.ModuleId;
import io.jonasg.kawa.http.AdminHttpSliceTestBase;
import io.jonasg.kawa.http.FakeDynamicConfigRepository;
import org.junit.jupiter.api.Test;

import java.util.HashMap;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static net.javacrumbs.jsonunit.assertj.JsonAssertions.assertThatJson;

/// Slice tests for [GetModulesHandler], [GetModuleHandler] and [PutModuleHandler].
class ModuleSliceTest extends AdminHttpSliceTestBase {

    // --- GET /modules -------------------------------------------------------------------------

    @Test
    void listsEveryModuleWithTheirExpectedDefaultValueWhenNothingIsStored() throws Exception {
        // given
        startServer();

        // when
        var response = send("GET", "/modules");

        // then
        assertThat(response).hasStatusCode(200);
        assertThatJson(response.body()).isEqualTo("""
                [
                  {"id":"data-flows","enabled":false,"available":true},
                  {"id":"governance","enabled":true,"available":true},
                  {"id":"mcp","enabled":false,"available":true},
                  {"id":"mcp-cimd","enabled":true,"available":true},
                  {"id":"rbac","enabled":true,"available":true},
                  {"id":"virtual-topics","enabled":true,"available":true}
                ]
                """);
    }

    @Test
    void listsEveryModuleWithItsStoredStateSortedById() throws Exception {
        // given
        repository = new FakeDynamicConfigRepository(
                DynamicConfig.empty()
                        .upsertModule(new ModuleConfig(ModuleId.GOVERNANCE, false))
                        .upsertModule(new ModuleConfig(ModuleId.VIRTUAL_TOPICS, false))
                        .upsertModule(new ModuleConfig(ModuleId.MCP, true)));
        startServer();

        // when
        var response = send("GET", "/modules");

        // then
        assertThat(response).hasStatusCode(200);
        assertThatJson(response.body()).isEqualTo("""
                [
                  {"id":"data-flows","enabled":false,"available":true},
                  {"id":"governance","enabled":false,"available":true},
                  {"id":"mcp","enabled":true,"available":true,"connectUrl":"https://kawa.example.com/mcp"},
                  {"id":"mcp-cimd","enabled":true,"available":true},
                  {"id":"rbac","enabled":true,"available":true},
                  {"id":"virtual-topics","enabled":false,"available":true}
                ]
                """);
    }

    @Test
    void listsAModuleWhoseStoredEntryHasNoValueWithItsDefaultState() throws Exception {
        // given
        repository = new FakeDynamicConfigRepository(snapshotWithoutAValueFor("rbac"));
        startServer();

        // when
        var response = send("GET", "/modules");

        // then
        assertThat(response).hasStatusCode(200);
        assertThatJson(response.body()).inPath("[?(@.id == 'rbac')]").isEqualTo("""
                [{"id":"rbac","enabled":true,"available":true}]
                """);
        assertThatJson(response.body()).inPath("[?(@.id == 'governance')]").isEqualTo("""
                [{"id":"governance","enabled":false,"available":true}]
                """);
    }

    @Test
    void reportsTheMcpConnectUrlOnlyWhileMcpIsOn() throws Exception {
        // given
        publicUrl = "https://kawa.example.com";
        startServer();

        // when
        var enableMcpResp = send("PUT", "/modules/mcp", """
                {"enabled":true}
                """);
        var whileOnResp = send("GET", "/modules");
        var disableMcpResp = send("PUT", "/modules/mcp", """
                {"enabled":false}
                """);
        var whileOffResp = send("GET", "/modules");

        // then
        assertThat(enableMcpResp).hasStatusCode(200);
        assertThat(whileOnResp).hasStatusCode(200);
        assertThatJson(whileOnResp.body()).inPath("[?(@.id == 'mcp')]").isEqualTo("""
                [{"id":"mcp","enabled":true,"available":true,"connectUrl":"https://kawa.example.com/mcp"}]
                """);
        assertThat(disableMcpResp).hasStatusCode(200);
        assertThat(whileOffResp).hasStatusCode(200);
        assertThatJson(whileOffResp.body()).inPath("[?(@.id == 'mcp')]").isEqualTo("""
                [{"id":"mcp","enabled":false,"available":true}]
                """);
    }

    @Test
    void reportsMcpAsUnavailableWithoutAPublicUrl() throws Exception {
        // given: switched on, then restarted without admin.publicUrl
        publicUrl = null;
        repository = new FakeDynamicConfigRepository(DynamicConfig.empty()
                .upsertModule(new ModuleConfig(ModuleId.MCP, true)));
        startServer();

        // when
        var modulesResp = send("GET", "/modules");

        // then
        assertThat(modulesResp).hasStatusCode(200);
        assertThatJson(modulesResp.body()).inPath("[?(@.id == 'mcp')]").isEqualTo("""
                [{"id":"mcp","enabled":true,"available":false,"unavailableReason":"set admin.publicUrl, the URL agents connect to"}]
                """);
    }

    // --- GET /modules/{id} --------------------------------------------------------------------

    @Test
    void getsAStoredModule() throws Exception {
        // given
        repository = new FakeDynamicConfigRepository(DynamicConfig.empty()
                .upsertModule(new ModuleConfig(ModuleId.RBAC, false)));
        startServer();

        // when
        var response = send("GET", "/modules/rbac");

        // then
        assertThat(response).hasStatusCode(200);
        assertThatJson(response.body()).isEqualTo("""
                {"id":"rbac","enabled":false,"available":true}
                """);
    }

    @Test
    void getsAModuleThatIsNotStoredAsEnabled() throws Exception {
        // given
        startServer();

        // when
        var response = send("GET", "/modules/rbac");

        // then
        assertThat(response).hasStatusCode(200);
        assertThatJson(response.body()).isEqualTo("""
                {"id":"rbac","enabled":true,"available":true}
                """);
    }

    @Test
    void getsAModuleWhoseStoredEntryHasNoValueWithItsDefaultState() throws Exception {
        // given
        repository = new FakeDynamicConfigRepository(snapshotWithoutAValueFor("rbac"));
        startServer();

        // when
        var response = send("GET", "/modules/rbac");

        // then
        assertThat(response).hasStatusCode(200);
        assertThatJson(response.body()).isEqualTo("""
                {"id":"rbac","enabled":true,"available":true}
                """);
    }

    @Test
    void getsAModuleOffByDefaultWhoseStoredEntryHasNoValueAsOff() throws Exception {
        // given
        repository = new FakeDynamicConfigRepository(snapshotWithoutAValueFor("mcp"));
        startServer();

        // when
        var response = send("GET", "/modules/mcp");

        // then
        assertThat(response).hasStatusCode(200);
        assertThatJson(response.body()).isEqualTo("""
                {"id":"mcp","enabled":false,"available":true}
                """);
    }

    /// A snapshot with module `governance` switched off and an entry without a value for `idWithoutValue`.
    private static DynamicConfig snapshotWithoutAValueFor(String idWithoutValue) {
        var modules = new HashMap<String, ModuleConfig>();
        modules.put(idWithoutValue, null);
        modules.put("governance", new ModuleConfig(ModuleId.GOVERNANCE, false));
        return new DynamicConfig(null, null, null, null, null, modules, null);
    }

    @Test
    void getOfAnUnknownModuleIsNotFound() throws Exception {
        // given
        startServer();

        // when
        var response = send("GET", "/modules/rbca");

        // then
        assertThat(response).hasStatusCode(404);
        assertThat(response.body()).contains("module 'rbca' not found");
    }

    // --- PUT /modules/{id} --------------------------------------------------------------------

    @Test
    void storesAModule() throws Exception {
        // given
        startServer();

        // when
        var response = send("PUT", "/modules/virtual-topics", """
                {"enabled":false}
                """);

        // then
        assertThat(response).hasStatusCode(200);
        assertThatJson(response.body()).isEqualTo("""
                {"id":"virtual-topics","enabled":false,"available":true}
                """);
        assertThat(repository.getActiveConfigOrEmpty().modules().get("virtual-topics"))
                .withFailMessage(() -> "module 'virtual-topics' was not stored: " + repository.getActiveConfigOrEmpty().modules())
                .isEqualTo(new ModuleConfig(ModuleId.VIRTUAL_TOPICS, false));
    }

    @Test
    void switchesDataFlowsOn() throws Exception {
        // given
        startServer();

        // when
        var putModuleResp = send("PUT", "/modules/data-flows", """
                {"enabled":true}
                """);

        // then
        assertThat(putModuleResp).hasStatusCode(200);
        assertThatJson(putModuleResp.body()).isEqualTo("""
                {"id":"data-flows","enabled":true,"available":true}
                """);
        assertThat(repository.getActiveConfigOrEmpty().modules().get("data-flows"))
                .withFailMessage(() -> "module 'data-flows' was not stored: " + repository.getActiveConfigOrEmpty().modules())
                .isEqualTo(new ModuleConfig(ModuleId.DATA_FLOWS, true));
    }

    @Test
    void switchesClientIdMetadataDocumentsOffAndOnThroughTheMcpCimdModule() throws Exception {
        // given: on by default
        startServer();
        var initially = send("GET", "/modules/mcp-cimd");

        // when
        var off = send("PUT", "/modules/mcp-cimd", """
                {"enabled":false}
                """);

        // then
        assertThatJson(initially.body()).isEqualTo("""
                {"id":"mcp-cimd","enabled":true,"available":true}
                """);
        assertThat(off).hasStatusCode(200);
        assertThat(repository.getActiveConfigOrEmpty().modules().get("mcp-cimd"))
                .withFailMessage(() -> "module 'mcp-cimd' was not stored: " + repository.getActiveConfigOrEmpty().modules())
                .isEqualTo(new ModuleConfig(ModuleId.MCP_CIMD, false));
    }

    @Test
    void replacesAStoredModule() throws Exception {
        // given
        repository = new FakeDynamicConfigRepository(DynamicConfig.empty()
                .upsertModule(new ModuleConfig(ModuleId.RBAC, false)));
        startServer();

        // when
        var response = send("PUT", "/modules/rbac?consistency=applied", """
                {"enabled":true}
                """);

        // then
        assertThat(response).hasStatusCode(200);
        assertThat(repository.getActiveConfigOrEmpty().modules().get("rbac").enabled())
                .withFailMessage(() -> "module 'rbac' was not switched back on")
                .isTrue();
    }

    @Test
    void putOfAnUnknownModuleIsNotFound() throws Exception {
        // given
        startServer();

        // when
        var response = send("PUT", "/modules/rbca", """
                {"enabled":false}
                """);

        // then
        assertThat(response).hasStatusCode(404);
        assertThat(response.body()).contains("module 'rbca' not found");
        assertThat(repository.getActiveConfigOrEmpty().modules())
                .withFailMessage(() -> "an unknown module was stored: " + repository.getActiveConfigOrEmpty().modules())
                .isEmpty();
    }

    @Test
    void refusesToSwitchMcpOnWithoutAPublicUrl() throws Exception {
        // given
        publicUrl = null;
        startServer();

        // when
        var response = send("PUT", "/modules/mcp", """
                {"enabled":true}
                """);

        // then
        assertThat(response).hasStatusCode(409);
        assertThat(response.body()).contains("module 'mcp': set admin.publicUrl");
        assertThat(repository.getActiveConfigOrEmpty().modules())
                .withFailMessage(() -> "module 'mcp' was stored although admin.publicUrl is not set: " + repository.getActiveConfigOrEmpty().modules())
                .doesNotContainKey("mcp");
    }

    @Test
    void switchesMcpOffWhileItIsUnavailable() throws Exception {
        // given: switched on, then restarted without admin.publicUrl
        publicUrl = null;
        repository = new FakeDynamicConfigRepository(DynamicConfig.empty()
                .upsertModule(new ModuleConfig(ModuleId.MCP, true)));
        startServer();

        // when
        var disableMcpResp = send("PUT", "/modules/mcp", """
                {"enabled":false}
                """);

        // then
        assertThat(disableMcpResp).hasStatusCode(200);
        assertThat(repository.getActiveConfigOrEmpty().modules().get("mcp"))
                .withFailMessage(() -> "module 'mcp' was not switched off while unavailable: " + repository.getActiveConfigOrEmpty().modules())
                .isEqualTo(new ModuleConfig(ModuleId.MCP, false));
    }

    @Test
    void putWithoutEnabledIsABadRequest() throws Exception {
        // given
        startServer();

        // when
        var response = send("PUT", "/modules/rbac", "{}");

        // then
        assertThat(response).hasStatusCode(400);
        assertThat(response.body()).contains("module 'rbac': enabled is required");
    }
}
