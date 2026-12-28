package io.jonasg.kawa.rbac;

import io.jonasg.kawa.config.AclConfig;
import io.jonasg.kawa.config.GroupConfig;
import io.jonasg.kawa.config.RbacConfig;
import io.jonasg.kawa.config.ResourceConfig;
import io.jonasg.kawa.config.RoleConfig;
import io.jonasg.kawa.config.VirtualTopicConfig;
import io.jonasg.kawa.core.GatewayContext;
import io.jonasg.kawa.core.InterceptorPipeline;
import io.jonasg.kawa.core.Request;
import io.jonasg.kawa.core.Response;
import io.jonasg.kawa.virtualtopic.VirtualTopicInterceptor;
import io.jonasg.kawa.virtualtopic.VirtualTopicManager;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.resource.ResourceType;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class MetadataAuthorizationCheckTest {

    private static RbacAuthorizer authorizer(AclConfig... acls) {
        return new RbacAuthorizer(new RbacConfig(
                Map.of("admin", new RoleConfig(List.of(acls))),
                Map.of("admins", new GroupConfig(List.of("alice"), List.of("admin")))));
    }

    private static AclConfig topicAcl(String topic, AclOperation operation) {
        return new AclConfig(new ResourceConfig(ResourceType.TOPIC, topic), operation);
    }

    private static GatewayContext context(String principal) {
        return new GatewayContext("source", 0L, principal);
    }

    private static Request metadataRequest(String... topics) {
        var body = new MetadataRequestData();
        if (topics.length > 0) {
            for (String topic : topics) {
                body.topics().add(new MetadataRequestData.MetadataRequestTopic().setName(topic));
            }
        } else {
            body.setTopics(null); // list-all
        }
        return new TestRequest(ApiKeys.METADATA.id, (short) 12, body);
    }

    private static Request metadataRequest(MetadataRequestData body) {
        return new TestRequest(ApiKeys.METADATA.id, (short) 12, body);
    }

    private static Response metadataResponse(MetadataResponseData body) {
        return new TestResponse(ApiKeys.METADATA.id, body);
    }

    private static MetadataResponseData brokerResponse(String... topics) {
        var body = new MetadataResponseData();
        for (String topic : topics) {
            body.topics().add(new MetadataResponseData.MetadataResponseTopic()
                    .setName(topic).setErrorCode((short) 0));
        }
        return body;
    }

    /// RBAC and virtual topics in the order `KafkaGateway` runs them, so a test sees the Metadata
    /// response the client receives.
    private static InterceptorPipeline gateway(RbacAuthorizer authorizer, VirtualTopicManager virtualTopics) {
        return new InterceptorPipeline(List.of(
                new AuthorizationInterceptor(authorizer, virtualTopics),
                new VirtualTopicInterceptor(virtualTopics)));
    }

    @Test
    void listsVirtualTopicWhenAnotherOnSamePhysicalTopicIsDenied() {
        // given
        var gateway = gateway(
                authorizer(topicAcl("orders-eu", AclOperation.DESCRIBE)),
                new VirtualTopicManager(Map.of(
                        "orders-eu", new VirtualTopicConfig("orders-v2"),
                        "orders-us", new VirtualTopicConfig("orders-v2"))
                )
        );
        var ctx = context("alice");
        gateway.onRequest(ctx, metadataRequest("orders-eu"));

        // when
        var response = metadataResponse(brokerResponse("orders-v2"));
        gateway.onResponse(ctx, response);

        // then
        var topics = ((MetadataResponseData) response.body()).topics().stream()
                .map(MetadataResponseData.MetadataResponseTopic::name)
                .toList();
        assertThat(topics)
                .withFailMessage(() -> "Alice may describe 'orders-eu' but did not get only 'orders-eu' (both on 'orders-v2'), got %s"
                        .formatted(topics))
                .containsExactly("orders-eu");
    }

    @Test
    void listAllListsVirtualTopicWhenAnotherOnSamePhysicalTopicIsDenied() {
        // given
        var gateway = gateway(authorizer(topicAcl("orders-eu", AclOperation.DESCRIBE)), new VirtualTopicManager(Map.of(
                "orders-eu", new VirtualTopicConfig("orders-v2"),
                "orders-us", new VirtualTopicConfig("orders-v2"))));
        var ctx = context("alice");
        gateway.onRequest(ctx, metadataRequest());
        var response = metadataResponse(brokerResponse("orders-v2"));

        // when
        gateway.onResponse(ctx, response);

        // then
        var topics = ((MetadataResponseData) response.body()).topics().stream()
                .map(MetadataResponseData.MetadataResponseTopic::name)
                .toList();
        assertThat(topics)
                .withFailMessage(() -> "Alice may describe 'orders-eu' but did not see only 'orders-eu' (both on 'orders-v2'), got %s"
                        .formatted(topics))
                .containsExactly("orders-eu");
    }

    @Test
    void stripsDeniedNamedTopicAndMergesUnknownTopicIntoResponse() {
        var interceptor = new AuthorizationInterceptor(
                authorizer(topicAcl("orders", AclOperation.DESCRIBE)),
                new VirtualTopicManager(Map.of()));
        var ctx = context("alice");
        var request = metadataRequest("orders", "banned");

        interceptor.onRequest(ctx, request);

        assertThat(ctx.isShortCircuited()).isFalse();
        var body = (MetadataRequestData) request.body();
        assertThat(body.topics()).hasSize(1);
        assertThat(body.topics().iterator().next().name()).isEqualTo("orders");

        var response = metadataResponse(brokerResponse("orders"));
        interceptor.onResponse(ctx, response);

        var responseBody = (MetadataResponseData) response.body();
        assertThat(responseBody.topics()).hasSize(2);
        var banned = responseBody.topics().stream()
                .filter(t -> t.name().equals("banned")).findFirst().orElseThrow();
        assertThat(banned.errorCode()).isEqualTo(Errors.UNKNOWN_TOPIC_OR_PARTITION.code());
    }

    @Test
    void shortCircuitsMetadataWhenEveryNamedTopicIsDenied() {
        var interceptor = new AuthorizationInterceptor(authorizer(),
                new VirtualTopicManager(Map.of()));
        var ctx = context("alice");
        var request = metadataRequest("banned");

        interceptor.onRequest(ctx, request);

        assertThat(ctx.isShortCircuited()).isTrue();
        var result = ctx.shortCircuitResult();
        assertThat(result.body()).isInstanceOf(MetadataResponseData.class);
        var response = (MetadataResponseData) result.body();
        assertThat(response.topics()).hasSize(1);
        assertThat(response.topics().iterator().next().name()).isEqualTo("banned");
        assertThat(response.topics().iterator().next().errorCode())
                .isEqualTo(Errors.UNKNOWN_TOPIC_OR_PARTITION.code());
    }

    @Test
    void filtersListAllResponseToOnlyDescribableTopics() {
        var interceptor = new AuthorizationInterceptor(
                authorizer(topicAcl("orders", AclOperation.DESCRIBE)),
                new VirtualTopicManager(Map.of()));
        var ctx = context("alice");
        var request = metadataRequest(); // list-all, topics() == null

        interceptor.onRequest(ctx, request);

        assertThat(ctx.isShortCircuited()).isFalse();

        var response = metadataResponse(brokerResponse("orders", "banned"));
        interceptor.onResponse(ctx, response);

        var responseBody = (MetadataResponseData) response.body();
        assertThat(responseBody.topics()).hasSize(1);
        assertThat(responseBody.topics().iterator().next().name()).isEqualTo("orders");
    }

    @Test
    void listAllListsVirtualTopicUnderItsVirtualNameWhenOnlyItIsDescribable() {
        // given
        var gateway = gateway(authorizer(topicAcl("orders", AclOperation.DESCRIBE)),
                new VirtualTopicManager(Map.of("orders", new VirtualTopicConfig("orders-physical"))));
        var ctx = context("alice");
        gateway.onRequest(ctx, metadataRequest());
        var response = metadataResponse(brokerResponse("orders-physical", "banned"));

        // when
        gateway.onResponse(ctx, response);

        // then
        assertThat(topicNames(response))
                .withFailMessage(() -> "Alice may describe only 'orders' (on 'orders-physical') but list-all returned %s"
                        .formatted(topicNames(response)))
                .containsExactly("orders");
    }

    @Test
    void synthesizedDenialEntrySurvivesListAllRemoveIfPass() {
        // Regression for the ordering bug: the synthesized UNKNOWN_TOPIC_OR_PARTITION entries
        // from the specific-topics path must be appended AFTER the list-all removeIf pass, or
        // removeIf would delete them again (the principal is by definition denied DESCRIBE on
        // them). This test proves the correct ordering.
        var interceptor = new AuthorizationInterceptor(
                authorizer(topicAcl("orders", AclOperation.DESCRIBE)),
                new VirtualTopicManager(Map.of()));
        var ctx = context("alice");
        var request = metadataRequest("orders", "banned");

        interceptor.onRequest(ctx, request);

        assertThat(ctx.isShortCircuited()).isFalse();

        var response = metadataResponse(brokerResponse("orders"));
        interceptor.onResponse(ctx, response);

        var responseBody = (MetadataResponseData) response.body();
        assertThat(responseBody.topics()).hasSize(2);
        var banned = responseBody.topics().stream()
                .filter(t -> t.name().equals("banned")).findFirst().orElseThrow();
        assertThat(banned.errorCode()).isEqualTo(Errors.UNKNOWN_TOPIC_OR_PARTITION.code());
    }

    private static final Uuid ORDERS_ID = Uuid.randomUuid();

    private static List<String> topicNames(Response response) {
        return ((MetadataResponseData) response.body()).topics().stream()
                .map(MetadataResponseData.MetadataResponseTopic::name)
                .toList();
    }

    private static MetadataResponseData.MetadataResponseTopic entry(Response response, String name) {
        return ((MetadataResponseData) response.body()).topics().stream()
                .filter(topic -> topic.name().equals(name))
                .findFirst()
                .orElseThrow(() -> new AssertionError("No entry for '%s' in %s".formatted(name, topicNames(response))));
    }

    /// The broker's answer for a physical topic with one partition and a topic id.
    private static MetadataResponseData brokerResponseWithPartition(String topic) {
        var body = new MetadataResponseData();
        var entry = new MetadataResponseData.MetadataResponseTopic()
                .setName(topic).setTopicId(ORDERS_ID).setErrorCode((short) 0);
        entry.partitions().add(new MetadataResponseData.MetadataResponsePartition()
                .setPartitionIndex(0).setLeaderId(1).setReplicaNodes(List.of(1)).setIsrNodes(List.of(1)));
        body.topics().add(entry);
        return body;
    }

    private static VirtualTopicManager ordersVirtualTopics() {
        return new VirtualTopicManager(new LinkedHashMap<>(Map.of(
                "orders-v2", new VirtualTopicConfig("crm.orders"))));
    }

    private static VirtualTopicManager twoVirtualTopicsOnOrders() {
        var topics = new LinkedHashMap<String, VirtualTopicConfig>();
        topics.put("orders-eu", new VirtualTopicConfig("crm.orders"));
        topics.put("orders-us", new VirtualTopicConfig("crm.orders"));
        return new VirtualTopicManager(topics);
    }

    private static VirtualTopicManager telemetryVirtualTopics() {
        return new VirtualTopicManager(Map.of("telemetry-live", new VirtualTopicConfig("telemetry.raw")));
    }

    /// Sends a list-all Metadata request through the gateway and returns the response the client gets.
    private static Response listAll(RbacAuthorizer authorizer, VirtualTopicManager virtualTopics, String... brokerTopics) {
        var gateway = gateway(authorizer, virtualTopics);
        var ctx = context("alice");
        gateway.onRequest(ctx, metadataRequest());
        var response = metadataResponse(brokerResponse(brokerTopics));
        gateway.onResponse(ctx, response);
        return response;
    }

    /// Sends a Metadata request naming `names` through the gateway and returns the response the client gets.
    private static Response named(RbacAuthorizer authorizer, VirtualTopicManager virtualTopics,
                                  String physicalAnswer, String... names) {
        var gateway = gateway(authorizer, virtualTopics);
        var ctx = context("alice");
        var request = metadataRequest(names);
        gateway.onRequest(ctx, request);
        if (ctx.isShortCircuited()) {
            return metadataResponse((MetadataResponseData) ctx.shortCircuitResult().body());
        }
        var response = metadataResponse(brokerResponseWithPartition(physicalAnswer));
        gateway.onResponse(ctx, response);
        return response;
    }

    @Test
    void listAllListsPhysicalTopicUnderItsNameWhenDescribable() {
        // given
        var authorizer = authorizer(topicAcl("telemetry.raw", AclOperation.DESCRIBE));

        // when
        var response = listAll(authorizer, telemetryVirtualTopics(), "telemetry.raw");

        // then
        assertThat(topicNames(response))
                .withFailMessage(() -> "Alice may describe 'telemetry.raw' but list-all returned only %s"
                        .formatted(topicNames(response)))
                .containsExactly("telemetry.raw");
    }

    @Test
    void listAllOmitsPhysicalTopicWithoutDescribeEvenWhenAVirtualTopicMapsToIt() {
        // given
        var authorizer = authorizer(topicAcl("other", AclOperation.DESCRIBE));

        // when
        var response = listAll(authorizer, telemetryVirtualTopics(), "telemetry.raw", "other");

        // then
        assertThat(topicNames(response))
                .withFailMessage(() -> "Alice may not describe 'telemetry.raw' or 'telemetry-live' but list-all returned %s"
                        .formatted(topicNames(response)))
                .containsExactly("other");
    }

    @Test
    void listAllListsOnlyTheVirtualTopicWhenOnlyItIsDescribable() {
        // given
        var authorizer = authorizer(topicAcl("orders-v2", AclOperation.DESCRIBE));

        // when
        var response = listAll(authorizer, ordersVirtualTopics(), "crm.orders");

        // then
        assertThat(topicNames(response))
                .withFailMessage(() -> "Alice may describe only 'orders-v2' but list-all returned %s"
                        .formatted(topicNames(response)))
                .containsExactly("orders-v2");
    }

    @Test
    void listAllListsPhysicalTopicAndOnlyTheDescribableVirtualTopic() {
        // given
        var authorizer = authorizer(
                topicAcl("crm.orders", AclOperation.DESCRIBE),
                topicAcl("orders-eu", AclOperation.DESCRIBE));

        // when
        var response = listAll(authorizer, twoVirtualTopicsOnOrders(), "crm.orders");

        // then
        assertThat(topicNames(response))
                .withFailMessage(() -> "Alice may describe 'crm.orders' and 'orders-eu' but list-all returned %s"
                        .formatted(topicNames(response)))
                .containsExactlyInAnyOrder("crm.orders", "orders-eu");
    }

    @Test
    void listAllListsEachDescribableVirtualTopicButNotThePhysicalTopicWithoutDescribe() {
        // given
        var authorizer = authorizer(
                topicAcl("orders-eu", AclOperation.DESCRIBE),
                topicAcl("orders-us", AclOperation.DESCRIBE));

        // when
        var response = listAll(authorizer, twoVirtualTopicsOnOrders(), "crm.orders");

        // then
        assertThat(topicNames(response))
                .withFailMessage(() -> "Alice may describe both virtual topics but not 'crm.orders', list-all returned %s"
                        .formatted(topicNames(response)))
                .containsExactlyInAnyOrder("orders-eu", "orders-us");
    }

    @Test
    void listAllListsPhysicalTopicForPrincipalWithOnlyWrite() {
        // given
        var authorizer = authorizer(topicAcl("telemetry.raw", AclOperation.WRITE));

        // when
        var response = listAll(authorizer, telemetryVirtualTopics(), "telemetry.raw");

        // then
        assertThat(topicNames(response))
                .withFailMessage(() -> "Alice may WRITE 'telemetry.raw' (implying DESCRIBE) but list-all returned %s"
                        .formatted(topicNames(response)))
                .containsExactly("telemetry.raw");
    }

    @Test
    void namedRequestForPhysicalTopicIsAnsweredUnderThePhysicalNameOnly() {
        // given
        var authorizer = authorizer(
                topicAcl("crm.orders", AclOperation.DESCRIBE),
                topicAcl("orders-v2", AclOperation.DESCRIBE));

        // when
        var response = named(authorizer, ordersVirtualTopics(), "crm.orders", "crm.orders");

        // then
        assertThat(topicNames(response))
                .withFailMessage(() -> "A request for 'crm.orders' was not answered under only that name, got %s"
                        .formatted(topicNames(response)))
                .containsExactly("crm.orders");
    }

    @Test
    void namedRequestForVirtualTopicIsAnsweredUnderTheVirtualNameOnly() {
        // given
        var authorizer = authorizer(
                topicAcl("crm.orders", AclOperation.DESCRIBE),
                topicAcl("orders-v2", AclOperation.DESCRIBE));

        // when
        var response = named(authorizer, ordersVirtualTopics(), "crm.orders", "orders-v2");

        // then
        assertThat(topicNames(response))
                .withFailMessage(() -> "A request for 'orders-v2' was not answered under only that name, got %s"
                        .formatted(topicNames(response)))
                .containsExactly("orders-v2");
    }

    @Test
    void namedRequestForPhysicalAndVirtualTopicAnswersBothWithTheirOwnTopicIdAndTheSamePartitions() {
        // given
        var authorizer = authorizer(
                topicAcl("crm.orders", AclOperation.DESCRIBE),
                topicAcl("orders-v2", AclOperation.DESCRIBE));

        // when
        var response = named(authorizer, ordersVirtualTopics(), "crm.orders", "crm.orders", "orders-v2");

        // then
        assertThat(topicNames(response))
                .withFailMessage(() -> "A request for 'crm.orders' and 'orders-v2' was not answered under both names, got %s"
                        .formatted(topicNames(response)))
                .containsExactlyInAnyOrder("crm.orders", "orders-v2");
        var physical = entry(response, "crm.orders");
        var virtual = entry(response, "orders-v2");
        assertThat(physical.topicId()).isEqualTo(ORDERS_ID);
        assertThat(virtual.topicId()).isNotIn(ORDERS_ID, Uuid.ZERO_UUID);
        assertThat(virtual.partitions()).isEqualTo(physical.partitions()).hasSize(1);
    }

    @Test
    void namedRequestForPhysicalTopicWithoutDescribeIsUnknownEvenWhenAVirtualTopicIsDescribable() {
        // given
        var authorizer = authorizer(topicAcl("orders-v2", AclOperation.DESCRIBE));

        // when
        var response = named(authorizer, ordersVirtualTopics(), "crm.orders", "crm.orders");

        // then
        assertThat(topicNames(response)).containsExactly("crm.orders");
        assertThat(entry(response, "crm.orders").errorCode())
                .withFailMessage(() -> "'crm.orders' was answered although Alice may only describe 'orders-v2'")
                .isEqualTo(Errors.UNKNOWN_TOPIC_OR_PARTITION.code());
    }

    @Test
    void namedRequestAnswersDescribableNameAndRefusesTheOther() {
        // given
        var authorizer = authorizer(topicAcl("orders-v2", AclOperation.DESCRIBE));

        // when
        var response = named(authorizer, ordersVirtualTopics(), "crm.orders", "crm.orders", "orders-v2");

        // then
        assertThat(topicNames(response)).containsExactlyInAnyOrder("crm.orders", "orders-v2");
        assertThat(entry(response, "orders-v2").errorCode())
                .withFailMessage(() -> "'orders-v2' was not answered although Alice may describe it")
                .isZero();
        assertThat(entry(response, "crm.orders").errorCode())
                .withFailMessage(() -> "'crm.orders' was answered although Alice may not describe it")
                .isEqualTo(Errors.UNKNOWN_TOPIC_OR_PARTITION.code());
    }

    @Test
    void namedRequestForPhysicalTopicIsAnsweredForPrincipalWithOnlyWrite() {
        // given
        var authorizer = authorizer(topicAcl("telemetry.raw", AclOperation.WRITE));

        // when
        var response = named(authorizer, telemetryVirtualTopics(), "telemetry.raw", "telemetry.raw");

        // then
        assertThat(topicNames(response)).containsExactly("telemetry.raw");
        assertThat(entry(response, "telemetry.raw").errorCode())
                .withFailMessage(() -> "'telemetry.raw' was refused although Alice may WRITE it (implying DESCRIBE)")
                .isZero();
    }

    private record TestRequest(int apiKey, short apiVersion, Object body) implements Request {
        @Override
        public String apiName() {
            return "test";
        }

        @Override
        public int correlationId() {
            return 42;
        }

        @Override
        public String clientId() {
            return "test";
        }
    }

    private record TestResponse(int apiKey, Object body) implements Response {
        @Override
        public String apiName() {
            return "test";
        }

        @Override
        public short apiVersion() {
            return 12;
        }

        @Override
        public int correlationId() {
            return 42;
        }
    }
}
