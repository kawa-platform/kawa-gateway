package io.jonasg.kawa.http.flows;

import io.jonasg.kawa.config.DataFlowsConfig;
import io.jonasg.kawa.config.DynamicConfig;
import io.jonasg.kawa.config.ModuleConfig;
import io.jonasg.kawa.config.ModuleId;
import io.jonasg.kawa.http.AdminHttpSliceTestBase;
import io.jonasg.kawa.http.FakeDynamicConfigRepository;
import org.junit.jupiter.api.Test;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static net.javacrumbs.jsonunit.assertj.JsonAssertions.assertThatJson;

/// Slice tests for [GetFlowSettingsHandler].
class GetFlowSettingsSliceTest extends AdminHttpSliceTestBase {

    @Test
    void returnsThirtyDaysRetentionWhenNothingIsStored() throws Exception {
        // given
        startServer();

        // when
        var settingsResp = send("GET", "/flows/settings");

        // then
        assertThat(settingsResp).hasStatusCode(200);
        assertThatJson(settingsResp.body()).isEqualTo("""
                {"retention":"30d"}
                """);
    }

    @Test
    void returnsTheStoredRetentionWhileTheModuleIsOff() throws Exception {
        // given
        repository = new FakeDynamicConfigRepository(DynamicConfig.empty()
                .upsertModule(new ModuleConfig(ModuleId.DATA_FLOWS, false))
                .updateDataFlows(new DataFlowsConfig("7d")));
        startServer();

        // when
        var settingsResp = send("GET", "/flows/settings");

        // then
        assertThat(settingsResp).hasStatusCode(200);
        assertThatJson(settingsResp.body()).isEqualTo("""
                {"retention":"7d"}
                """);
    }
}
