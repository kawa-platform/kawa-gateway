package io.jonasg.kawa.http.flows;

import io.jonasg.kawa.config.DataFlowsConfig;
import io.jonasg.kawa.config.DynamicConfig;
import io.jonasg.kawa.config.ModuleConfig;
import io.jonasg.kawa.config.ModuleId;
import io.jonasg.kawa.http.AdminHttpSliceTestBase;
import io.jonasg.kawa.http.FakeDynamicConfigRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static net.javacrumbs.jsonunit.assertj.JsonAssertions.assertThatJson;

/// Slice tests for [PutFlowSettingsHandler].
class PutFlowSettingsSliceTest extends AdminHttpSliceTestBase {

    @Test
    void storesTheRetentionAndPersistsSnapshot() throws Exception {
        // given
        startServer();

        // when
        var putSettingsResp = send("PUT", "/flows/settings", """
                {"retention":"7d"}
                """);
        var getSettingsResp = send("GET", "/flows/settings");

        // then
        assertThat(putSettingsResp).hasStatusCode(200);
        assertThatJson(putSettingsResp.body()).isEqualTo("""
                {"retention":"7d"}
                """);
        assertThatJson(getSettingsResp.body()).isEqualTo("""
                {"retention":"7d"}
                """);
        assertThat(repository.getActiveConfig().dataFlows())
                .withFailMessage(() -> "retention '7d' was not persisted: " + repository.getActiveConfig().dataFlows())
                .isEqualTo(new DataFlowsConfig("7d"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"1m", "90m", "1h", "12h", "1d", "10d", "365d"})
    void acceptsAPositiveNumberOfMinutesHoursOrDays(String retention) throws Exception {
        // given
        startServer();

        // when
        var putSettingsResp = send("PUT", "/flows/settings", "{\"retention\":\"" + retention + "\"}");

        // then
        assertThat(putSettingsResp).hasStatusCode(200);
        assertThatJson(putSettingsResp.body()).isEqualTo(Map.of("retention", retention));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"retention\":\"0d\"}",
            "{\"retention\":\"00d\"}",
            "{\"retention\":\"07d\"}",
            "{\"retention\":\"-1d\"}",
            "{\"retention\":\"1.5d\"}",
            "{\"retention\":\"7w\"}",
            "{\"retention\":\"7\"}",
            "{\"retention\":\"d\"}",
            "{\"retention\":\"abc\"}",
            "{\"retention\":\"\"}",
            "{}",
            "{\"retention\":null}",
            "{\"retention\":7}",
            "{\"retention\":[\"7d\"]}",
            "{\"retention\":{\"value\":\"7d\"}}",
            "{\"retention\":true}"
    })
    void rejectsAnInvalidRetentionAndKeepsTheStoredOne(String body) throws Exception {
        // given
        repository = new FakeDynamicConfigRepository(DynamicConfig.empty().updateDataFlows(new DataFlowsConfig("14d")));
        startServer();

        // when
        var putSettingsResp = send("PUT", "/flows/settings", body);

        // then
        assertThat(putSettingsResp).hasStatusCode(400);
        assertThatJson(putSettingsResp.body()).inPath("error").isString().contains("retention");
        assertThat(repository.getActiveConfig().dataFlows())
                .withFailMessage(() -> "a rejected body changed the retention: " + repository.getActiveConfig().dataFlows())
                .isEqualTo(new DataFlowsConfig("14d"));
    }

    @Test
    void storesTheRetentionWhileTheModuleIsOff() throws Exception {
        // given
        repository = new FakeDynamicConfigRepository(DynamicConfig.empty()
                .upsertModule(new ModuleConfig(ModuleId.DATA_FLOWS, false)));
        startServer();

        // when
        var putSettingsResp = send("PUT", "/flows/settings", """
                {"retention":"7d"}
                """);

        // then
        assertThat(putSettingsResp).hasStatusCode(200);
        assertThat(repository.getActiveConfig().dataFlows())
                .withFailMessage(() -> "retention was not stored while the module is off")
                .isEqualTo(new DataFlowsConfig("7d"));
    }

    @Test
    void reportsTheStoredRetentionOnEveryReplica() throws Exception {
        // given
        startServer();
        var otherReplica = startAnotherServer();

        // when
        var putSettingsResp = send("PUT", "/flows/settings?consistency=applied", """
                {"retention":"7d"}
                """);
        var otherSettingsResp = send(otherReplica, "GET", "/flows/settings", null, Map.of());

        // then
        assertThat(putSettingsResp).hasStatusCode(200);
        assertThatJson(otherSettingsResp.body()).isEqualTo("""
                {"retention":"7d"}
                """);
    }

    @Test
    void rejectsAnUnknownConsistency() throws Exception {
        // given
        startServer();

        // when
        var putSettingsResp = send("PUT", "/flows/settings?consistency=strong", """
                {"retention":"7d"}
                """);

        // then
        assertThat(putSettingsResp).hasStatusCode(400);
        assertThat(putSettingsResp.body()).contains("invalid consistency 'strong'");
        assertThat(repository.getActiveConfig().dataFlows())
                .withFailMessage(() -> "retention was stored although the consistency was rejected")
                .isEqualTo(new DataFlowsConfig(null));
    }
}
