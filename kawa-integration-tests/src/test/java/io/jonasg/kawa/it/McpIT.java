package io.jonasg.kawa.it;

import io.jonasg.kawa.config.AdminAuthConfig;
import io.jonasg.kawa.config.AdminConfig;
import io.jonasg.kawa.config.ModuleConfig;
import io.jonasg.kawa.config.ModuleId;
import io.modelcontextprotocol.client.McpClient;
import io.modelcontextprotocol.client.McpSyncClient;
import io.modelcontextprotocol.client.transport.HttpClientStreamableHttpTransport;
import io.modelcontextprotocol.spec.McpSchema;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static net.javacrumbs.jsonunit.assertj.JsonAssertions.assertThatJson;
import static org.assertj.core.api.Assertions.assertThat;

/// The gateway's MCP server, driven by the MCP SDK's own Streamable HTTP client against `/mcp` on the
/// admin port, so interop is checked against a real client rather than our reading of the spec.
class McpIT extends AdminHTTPTestSupport {

    private McpSyncClient client;

    /// `admin.publicUrl` is set, as the `mcp` module can only be switched on with it. With the `none`
    /// provider it is only reported as the connect URL, so it need not be the ephemeral admin port.
    @Override
    protected AdminConfig adminConfig() {
        return new AdminConfig(true, "127.0.0.1", 0, null, AdminAuthConfig.none(), "https://kawa.example.com");
    }

    /// The `mcp` module switched on, as it is off by default.
    @Override
    protected List<ModuleConfig> modules() {
        return List.of(new ModuleConfig(ModuleId.MCP, true), new ModuleConfig(ModuleId.DATA_FLOWS, true));
    }

    @Override
    protected Map<String, String> virtualTopics() {
        return Map.of("orders", "orders-v2");
    }

    @Override
    protected List<NewTopic> initialTopics() {
        return List.of(new NewTopic("orders-v2", 1, (short) 1), new NewTopic("flows-orders", 1, (short) 1));
    }

    @BeforeEach
    void connect() {
        client = McpClient.sync(HttpClientStreamableHttpTransport.builder(baseUrl()).endpoint("/mcp").build())
                .requestTimeout(Duration.ofSeconds(10))
                .build();
        client.initialize();
    }

    /// Switches the mcp module back on, so a test that switched it off cannot break the others.
    /// Switching it on when it already is changes nothing.
    @AfterEach
    void reEnableMcpAndDisconnect() throws Exception {
        try {
            setMcpModule(true);
            eventually(() -> assertThat(mcpStatus())
                    .withFailMessage(() -> "/mcp was not switched back on by the mcp module")
                    .isEqualTo(200));
        } finally {
            client.closeGracefully();
        }
    }

    @Test
    void advertisesTheListTopicsTool() {
        // when
        var tools = client.listTools().tools();

        // then
        assertThat(tools)
                .withFailMessage(() -> "MCP server did not advertise list_topics: " + tools)
                .extracting(McpSchema.Tool::name)
                .contains("list_topics");
    }

    @Test
    void mcpModuleSwitchesTheEndpointOffThroughTheConfigTopic() throws Exception {
        // when
        var disableMcpResp = setMcpModule(false);

        // then
        assertThat(disableMcpResp.statusCode())
                .withFailMessage(() -> "PUT /modules/mcp was not accepted: " + disableMcpResp.body())
                .isEqualTo(200);
        eventually(() -> assertThat(mcpStatus())
                .withFailMessage(() -> "/mcp was not switched off by the mcp module")
                .isEqualTo(404));
    }

    @Test
    void listTopicsReturnsTheGatewaysTopics() {
        eventually(() -> {
            // when
            var result = client.callTool(new McpSchema.CallToolRequest("list_topics", Map.of()));

            // then
            assertThat(result.isError())
                    .withFailMessage(() -> "list_topics failed: " + result.content())
                    .isFalse();
            assertThatJson(result.structuredContent()).inPath("virtualTopics[?(@.name == 'orders')].physicalTopic")
                    .isArray().containsExactly("orders-v2");
            assertThatJson(result.structuredContent()).inPath("physicalTopics[*].name").isArray().contains("orders-v2");
            String text = ((McpSchema.TextContent) result.content().getFirst()).text();
            assertThatJson(text)
                    .withFailMessage(() -> "the text content is not the structured content as JSON: " + text)
                    .isEqualTo(result.structuredContent());
        });
    }

    /// What clients do through the gateway reaches the flows topic on its next flush, every 30 seconds, and the
    /// graph from there: the one wait of the test, long enough for a flush and the read of its records.
    @Test
    void flowToolsAnswerWhatClientsDidThroughTheGateway() throws Exception {
        // given
        var producerProps = saslProps(gatewayBootstrap);
        producerProps.put(ProducerConfig.CLIENT_ID_CONFIG, "checkout-svc");
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(producerProps)) {
            producer.send(new ProducerRecord<>("flows-orders", "value")).get(30, TimeUnit.SECONDS);
        }
        var consumerProps = saslProps(gatewayBootstrap);
        consumerProps.put(ConsumerConfig.CLIENT_ID_CONFIG, "analytics-svc");
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "flows-readers");
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        try (var consumer = new KafkaConsumer<String, String>(consumerProps)) {
            consumer.subscribe(List.of("flows-orders"));
            for (int polls = 0; polls < 30 && consumer.poll(Duration.ofSeconds(1)).isEmpty(); polls++) {
                // the group needs a moment to assign the partition
            }
        }

        // when / then
        Awaitility.await("the flush of the flows and the read of its records")
                .atMost(Duration.ofSeconds(120))
                .pollInterval(Duration.ofSeconds(2))
                .untilAsserted(() -> {
                    var topicFlows = client.callTool(new McpSchema.CallToolRequest("get_topic_flows",
                            Map.of("topicName", "flows-orders")));
                    assertThat(topicFlows.isError()).withFailMessage(() -> "get_topic_flows failed: " + topicFlows.content())
                            .isFalse();
                    assertThatJson(topicFlows.structuredContent()).inPath("writers[*].application")
                            .isArray().containsExactly("checkout-svc");
                    assertThatJson(topicFlows.structuredContent()).inPath("writers[*].principal")
                            .isArray().containsExactly(DEFAULT_PRINCIPAL);
                    assertThatJson(topicFlows.structuredContent()).inPath("readers[*].application")
                            .isArray().containsExactly("analytics-svc");
                    assertThatJson(topicFlows.structuredContent()).inPath("readers[*].group")
                            .isArray().containsExactly("flows-readers");

                    var applicationFlows = client.callTool(new McpSchema.CallToolRequest("get_application_flows",
                            Map.of("application", "analytics-svc")));
                    assertThat(applicationFlows.isError())
                            .withFailMessage(() -> "get_application_flows failed: " + applicationFlows.content()).isFalse();
                    assertThatJson(applicationFlows.structuredContent()).inPath("applications[0].reads[*].topic")
                            .isArray().containsExactly("flows-orders");
                    assertThatJson(applicationFlows.structuredContent()).inPath("applications[0].reads[*].group")
                            .isArray().containsExactly("flows-readers");
                });
    }

    private HttpResponse<String> setMcpModule(boolean enabled) throws Exception {
        return httpExec(reqBuilder("/modules/mcp")
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString("{\"enabled\":" + enabled + "}"))
                .build());
    }

    private int mcpStatus() throws Exception {
        return httpExec(reqBuilder("/mcp")
                .header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream")
                .POST(HttpRequest.BodyPublishers.ofString("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\",\"params\":{}}"))
                .build()).statusCode();
    }
}
