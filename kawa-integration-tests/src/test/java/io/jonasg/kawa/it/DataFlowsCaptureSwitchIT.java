package io.jonasg.kawa.it;

import io.jonasg.kawa.dataflows.FlowEdge;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;

import java.net.http.HttpRequest;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;

/// With the data-flows module off nothing is counted; switched on at runtime, what follows is.
class DataFlowsCaptureSwitchIT extends AdminHTTPTestSupport {

    private static final String TOPIC = "switched";

    @Override
    protected List<NewTopic> initialTopics() {
        return List.of(new NewTopic(TOPIC, 1, (short) 1));
    }

    @Test
    void countsWritesOnlyOnceTheModuleIsSwitchedOn() throws Exception {
        // given
        gatewayProducer.send(new ProducerRecord<>(TOPIC, "while-off")).get(30, TimeUnit.SECONDS);
        assertThat(gateway.flowCapture().snapshot())
                .withFailMessage(() -> "writes were counted while the module is off")
                .isEmpty();

        // when
        var response = httpExec(reqBuilder("/modules/data-flows?consistency=applied")
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString("{\"enabled\":true}"))
                .build());
        assertThat(response).hasStatusCode(200);
        gatewayProducer.send(new ProducerRecord<>(TOPIC, "while-on")).get(30, TimeUnit.SECONDS);

        // then
        eventually(() -> assertThat(gateway.flowCapture().snapshot()).singleElement()
                .extracting(FlowEdge::topic)
                .isEqualTo(TOPIC));
    }
}
