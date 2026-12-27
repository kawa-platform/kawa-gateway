package io.jonasg.kawa.it;

import io.jonasg.kawa.config.ModuleConfig;
import io.jonasg.kawa.config.ModuleId;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.config.ConfigResource;
import org.junit.jupiter.api.Test;

import java.net.http.HttpRequest;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static net.javacrumbs.jsonunit.assertj.JsonAssertions.assertThatJson;

/// The data-flows module switched on at startup: the gateway creates the configured flows topic, and the
/// retention is managed through the admin API.
class DataFlowsTopicIT extends AdminHTTPTestSupport {

    private static final String FLOWS_TOPIC = "it-flows-at-startup";

    @Override
    protected String flowsTopic() {
        return FLOWS_TOPIC;
    }

    @Override
    protected List<ModuleConfig> modules() {
        return List.of(new ModuleConfig(ModuleId.DATA_FLOWS, true));
    }

    @Test
    void createsTheConfiguredFlowsTopicCompactedWithOnePartition() {
        // then
        eventually(() -> {
            TopicDescription description = brokerAdmin.describeTopics(List.of(FLOWS_TOPIC))
                    .allTopicNames().get(10, TimeUnit.SECONDS).get(FLOWS_TOPIC);
            assertThat(description.partitions()).hasSize(1);
            var resource = new ConfigResource(ConfigResource.Type.TOPIC, FLOWS_TOPIC);
            var config = brokerAdmin.describeConfigs(List.of(resource)).all().get(10, TimeUnit.SECONDS).get(resource);
            assertThat(config.get("cleanup.policy").value()).isEqualTo("compact");
        });
    }

    @Test
    void reportsTheRetentionStoredThroughTheAdminApi() throws Exception {
        // when
        var putSettingsResp = httpExec(reqBuilder("/flows/settings?consistency=applied")
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString("{\"retention\":\"7d\"}"))
                .build());
        var getSettingsResp = httpExec(reqBuilder("/flows/settings").GET().build());

        // then
        assertThat(putSettingsResp).hasStatusCode(200);
        assertThat(getSettingsResp).hasStatusCode(200);
        assertThatJson(getSettingsResp.body()).isEqualTo("""
                {"retention":"7d"}
                """);
    }
}
