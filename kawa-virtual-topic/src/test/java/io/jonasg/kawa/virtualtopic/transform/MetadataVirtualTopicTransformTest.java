package io.jonasg.kawa.virtualtopic.transform;

import io.jonasg.kawa.config.VirtualTopicConfig;
import io.jonasg.kawa.core.GatewayContext;
import io.jonasg.kawa.core.cluster.MetadataCache;
import io.jonasg.kawa.core.cluster.MetadataSnapshot;
import io.jonasg.kawa.core.cluster.TopicMetadata;
import io.jonasg.kawa.virtualtopic.VirtualTopicManager;
import io.jonasg.kawa.virtualtopic.VirtualTopicState;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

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
        assertThat(physical.topicId()).isEqualTo(ORDERS_ID);
        assertThat(virtual.topicId()).isNotIn(ORDERS_ID, Uuid.ZERO_UUID);
        assertThat(virtual.partitions()).isEqualTo(physical.partitions()).hasSize(1);
    }

    /// The topic ids a list-all on a new gateway instance answers, by name, when the broker reports `physicalId`.
    private static Map<String, Uuid> listedIds(Uuid physicalId) {
        var transform = new MetadataVirtualTopicTransform(virtualTopics());
        var context = context();
        transform.onRequest(context, new MetadataRequestData().setTopics(null));
        var response = brokerAnswer();
        response.topics().iterator().next().setTopicId(physicalId);
        transform.onResponse(context, response);
        return response.topics().stream().collect(Collectors.toMap(
                MetadataResponseData.MetadataResponseTopic::name, MetadataResponseData.MetadataResponseTopic::topicId));
    }

    @Test
    void answersTheSameTopicIdsFromSeparateGatewayInstances() {
        assertThat(listedIds(ORDERS_ID))
                .withFailMessage(() -> "Two gateway instances did not answer the same topic ids")
                .isEqualTo(listedIds(ORDERS_ID));
    }

    @Test
    void answersADifferentTopicIdForEveryNameOfAPhysicalTopic() {
        // when
        var ids = listedIds(ORDERS_ID);

        // then
        assertThat(ids.values())
                .withFailMessage(() -> "Names on one physical topic share a topic id: " + ids)
                .hasSize(3)
                .doesNotHaveDuplicates()
                .doesNotContain(Uuid.ZERO_UUID);
    }

    @Test
    void answersANewVirtualTopicIdOnceThePhysicalTopicIsRecreated() {
        // given
        var before = listedIds(ORDERS_ID);

        // when
        var after = listedIds(Uuid.randomUuid());

        // then
        assertThat(after.get("orders-eu"))
                .withFailMessage(() -> "'orders-eu' kept its topic id after its physical topic was recreated")
                .isNotEqualTo(before.get("orders-eu"));
    }

    @Test
    void answersNoTopicIdWhenTheBrokerReportsNone() {
        // when
        var ids = listedIds(Uuid.ZERO_UUID);

        // then
        assertThat(ids.values())
                .withFailMessage(() -> "A topic id was made up although the broker reports none: " + ids)
                .hasSize(3)
                .containsOnly(Uuid.ZERO_UUID);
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

    @Test
    void answersEachVirtualTopicIdWithTheErrorInternalFlagAndAuthorizedOperationsOfThePhysicalTopic() {
        // given
        var physicalId = new Uuid(3L, 1L);
        var cache = new MetadataCache();
        cache.update(MetadataSnapshot.of(
                Map.of("crm.orders", new TopicMetadata("crm.orders", List.of(), new UUID(3L, 1L))), Map.of(), null));
        var transform = new MetadataVirtualTopicTransform(virtualTopics(), cache);
        var context = context();
        VirtualTopicState.from(context).apiVersion((short) 12);
        var request = new MetadataRequestData();
        for (String name : List.of("orders-eu", "orders-us")) {
            request.topics().add(new MetadataRequestData.MetadataRequestTopic()
                    .setName("").setTopicId(VirtualTopicManager.topicId(name, physicalId)));
        }
        transform.onRequest(context, request);
        var response = brokerAnswer();
        response.topics().iterator().next()
                .setTopicId(physicalId)
                .setErrorCode(Errors.LEADER_NOT_AVAILABLE.code())
                .setIsInternal(true)
                .setTopicAuthorizedOperations(264);

        // when
        transform.onResponse(context, response);

        // then
        var entries = response.topics().stream()
                .map(topic -> tuple(topic.name(), topic.errorCode(), topic.isInternal(), topic.topicAuthorizedOperations()))
                .toList();
        assertThat(entries)
                .withFailMessage(() -> "Each virtual topic did not get the physical topic's error, internal flag and operations, got %s"
                        .formatted(entries))
                .containsExactlyInAnyOrder(
                        tuple("orders-eu", Errors.LEADER_NOT_AVAILABLE.code(), true, 264),
                        tuple("orders-us", Errors.LEADER_NOT_AVAILABLE.code(), true, 264));
    }
}
