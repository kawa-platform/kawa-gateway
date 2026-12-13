package io.jonasg.kawa.virtualtopic.transform;

import io.jonasg.kawa.config.VirtualTopicConfig;
import io.jonasg.kawa.core.GatewayContext;
import io.jonasg.kawa.virtualtopic.VirtualTopicManager;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/// Metadata as the client sees it when authorization hides nothing: a topic is answered under the name
/// the client used for it. Which names the principal may see is covered with RBAC in
/// `MetadataAuthorizationCheckTest`.
class MetadataVirtualTopicTransformTest {

    private static final Uuid ORDERS_ID = Uuid.randomUuid();

    private final MetadataVirtualTopicTransform transform = new MetadataVirtualTopicTransform(virtualTopics());

    private static VirtualTopicManager virtualTopics() {
        var topics = new LinkedHashMap<String, VirtualTopicConfig>();
        topics.put("orders-eu", new VirtualTopicConfig("crm.orders"));
        topics.put("orders-us", new VirtualTopicConfig("crm.orders"));
        return new VirtualTopicManager(topics);
    }

    private static GatewayContext context() {
        return new GatewayContext("source", 0L, "alice");
    }

    private static MetadataRequestData request(String... names) {
        var data = new MetadataRequestData();
        for (String name : names) {
            data.topics().add(new MetadataRequestData.MetadataRequestTopic().setName(name));
        }
        return data;
    }

    private static MetadataResponseData brokerAnswer() {
        var data = new MetadataResponseData();
        var topic = new MetadataResponseData.MetadataResponseTopic()
                .setName("crm.orders").setTopicId(ORDERS_ID).setErrorCode((short) 0);
        topic.partitions().add(new MetadataResponseData.MetadataResponsePartition()
                .setPartitionIndex(0).setLeaderId(1).setReplicaNodes(List.of(1)).setIsrNodes(List.of(1)));
        data.topics().add(topic);
        return data;
    }

    private static List<String> names(MetadataResponseData data) {
        return data.topics().stream().map(MetadataResponseData.MetadataResponseTopic::name).toList();
    }

    @Test
    void answersARequestForThePhysicalTopicUnderThePhysicalNameOnly() {
        // given
        var context = context();
        var request = request("crm.orders");
        transform.onRequest(context, request);
        var response = brokerAnswer();

        // when
        transform.onResponse(context, response);

        // then
        assertThat(names(response))
                .withFailMessage(() -> "A request for 'crm.orders' was not answered under only that name, got %s"
                        .formatted(names(response)))
                .containsExactly("crm.orders");
    }

    @Test
    void answersARequestForAVirtualTopicUnderTheVirtualNameOnly() {
        // given
        var context = context();
        var request = request("orders-eu");
        transform.onRequest(context, request);
        var response = brokerAnswer();

        // when
        transform.onResponse(context, response);

        // then
        assertThat(names(response))
                .withFailMessage(() -> "A request for 'orders-eu' was not answered under only that name, got %s"
                        .formatted(names(response)))
                .containsExactly("orders-eu");
    }

    @Test
    void answersARequestForThePhysicalAndAVirtualTopicUnderBothNamesWithTheSamePartitions() {
        // given
        var context = context();
        var request = request("crm.orders", "orders-eu");
        transform.onRequest(context, request);
        var response = brokerAnswer();

        // when
        transform.onResponse(context, response);

        // then
        assertThat(names(response))
                .withFailMessage(() -> "A request for 'crm.orders' and 'orders-eu' was not answered under both names, got %s"
                        .formatted(names(response)))
                .containsExactlyInAnyOrder("crm.orders", "orders-eu");
        var physical = response.topics().stream().filter(t -> t.name().equals("crm.orders")).findFirst().orElseThrow();
        var virtual = response.topics().stream().filter(t -> t.name().equals("orders-eu")).findFirst().orElseThrow();
        assertThat(virtual.topicId()).isEqualTo(physical.topicId()).isEqualTo(ORDERS_ID);
        assertThat(virtual.partitions()).isEqualTo(physical.partitions()).hasSize(1);
    }

    @Test
    void listAllListsThePhysicalTopicAndEveryVirtualTopicOnIt() {
        // given
        var context = context();
        var request = new MetadataRequestData().setTopics(null);
        transform.onRequest(context, request);
        var response = brokerAnswer();

        // when
        transform.onResponse(context, response);

        // then
        assertThat(names(response))
                .withFailMessage(() -> "List-all did not list 'crm.orders' and both virtual topics, got %s"
                        .formatted(names(response)))
                .containsExactlyInAnyOrder("crm.orders", "orders-eu", "orders-us");
    }
}
