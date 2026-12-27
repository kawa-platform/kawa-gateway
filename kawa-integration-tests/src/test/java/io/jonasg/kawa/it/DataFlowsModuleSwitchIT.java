package io.jonasg.kawa.it;

import org.apache.kafka.clients.admin.TopicDescription;
import org.junit.jupiter.api.Test;

import java.net.http.HttpRequest;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;

/// The data-flows module switched on at runtime: nothing is created while it is off, and switching it on
/// creates the flows topic without a restart.
class DataFlowsModuleSwitchIT extends AdminHTTPTestSupport {

    private static final String FLOWS_TOPIC = "it-flows-on-switch";

    @Override
    protected String flowsTopic() {
        return FLOWS_TOPIC;
    }

    @Test
    void createsTheFlowsTopicOnlyOnceTheModuleIsSwitchedOn() throws Exception {
        // given: a snapshot applied while the module is off
        put("/flows/settings?consistency=applied", "{\"retention\":\"7d\"}");
        assertThat(brokerAdmin.listTopics().names().get(10, TimeUnit.SECONDS))
                .withFailMessage(() -> "the flows topic was created while the module is off")
                .doesNotContain(FLOWS_TOPIC);

        // when
        put("/modules/data-flows?consistency=applied", "{\"enabled\":true}");

        // then
        eventually(() -> {
            TopicDescription description = brokerAdmin.describeTopics(List.of(FLOWS_TOPIC))
                    .allTopicNames().get(10, TimeUnit.SECONDS).get(FLOWS_TOPIC);
            assertThat(description.partitions()).hasSize(1);
        });
    }

    private void put(String path, String body) throws Exception {
        var response = httpExec(reqBuilder(path)
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(body))
                .build());
        assertThat(response).hasStatusCode(200);
    }
}
