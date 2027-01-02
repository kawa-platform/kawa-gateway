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
import io.jonasg.kawa.core.cluster.MetadataCache;
import io.jonasg.kawa.core.cluster.MetadataSnapshot;
import io.jonasg.kawa.core.cluster.TopicMetadata;
import io.jonasg.kawa.virtualtopic.FetchSessionRegistry;
import io.jonasg.kawa.virtualtopic.VirtualTopicInterceptor;
import io.jonasg.kawa.virtualtopic.VirtualTopicManager;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.resource.ResourceType;
import org.assertj.core.groups.Tuple;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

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

    @Test
    void answersDeniedTopicIdAmongTheUnknownOnesInTheOrderAskedFor() {
        // given
        var allowedId = new Uuid(1L, 1L);
        var firstUnknownId = new Uuid(1L, 2L);
        var deniedId = new Uuid(1L, 3L);
        var secondUnknownId = new Uuid(1L, 4L);
        var gateway = gateway(authorizer(topicAcl("orders", AclOperation.DESCRIBE)), new VirtualTopicManager(Map.of()));
        var ctx = context("alice");
        var request = new MetadataRequestData();
        for (Uuid topicId : List.of(allowedId, firstUnknownId, deniedId, secondUnknownId)) {
            request.topics().add(new MetadataRequestData.MetadataRequestTopic().setName(null).setTopicId(topicId));
        }
        gateway.onRequest(ctx, metadataRequest(request));
        var brokerAnswer = new MetadataResponseData();
        for (Uuid topicId : List.of(secondUnknownId, firstUnknownId)) {
            brokerAnswer.topics().add(new MetadataResponseData.MetadataResponseTopic()
                    .setName(null).setTopicId(topicId).setErrorCode(Errors.UNKNOWN_TOPIC_ID.code()));
        }
        brokerAnswer.topics().add(new MetadataResponseData.MetadataResponseTopic().setName("orders").setTopicId(allowedId));
        brokerAnswer.topics().add(new MetadataResponseData.MetadataResponseTopic().setName("banned").setTopicId(deniedId));
        var response = metadataResponse(brokerAnswer);

        // when
        gateway.onResponse(ctx, response);

        // then
        var topics = ((MetadataResponseData) response.body()).topics().stream().toList();
        var topicIds = topics.stream().map(MetadataResponseData.MetadataResponseTopic::topicId).toList();
        assertThat(topicIds)
                .withFailMessage(() -> "Alice did not get the unknown ids, the denied %s among them, in the order asked for and before %s, got %s"
                        .formatted(deniedId, allowedId, topicIds))
                .containsExactly(firstUnknownId, deniedId, secondUnknownId, allowedId);
        var errorCodes = topics.stream().map(MetadataResponseData.MetadataResponseTopic::errorCode).toList();
        var unknown = Errors.UNKNOWN_TOPIC_ID.code();
        assertThat(errorCodes)
                .withFailMessage(() -> "Alice did not get UNKNOWN_TOPIC_ID for every id but the allowed one, got %s".formatted(errorCodes))
                .containsExactly(unknown, unknown, unknown, Errors.NONE.code());
    }

    private static final Uuid CRM_ORDERS_ID = new Uuid(2L, 1L);
    private static final Uuid SALARIES_ID = new Uuid(2L, 2L);
    private static final Uuid DOOMED_ID = new Uuid(2L, 3L);
    private static final Uuid PAYMENTS_ID = new Uuid(2L, 4L);
    private static final Uuid LATE_ID = new Uuid(2L, 5L);
    private static final Uuid RANDOM_ID = new Uuid(2L, 6L);

    /// The id clients know the virtual topic `name` by.
    private static Uuid virtualId(String name, Uuid physicalId) {
        return VirtualTopicManager.topicId(name, physicalId);
    }

    /// The gateway's metadata, knowing `topics` by these ids.
    private static MetadataCache metadataKnowing(Map<String, Uuid> topics) {
        var byName = new LinkedHashMap<String, TopicMetadata>();
        topics.forEach((name, id) -> byName.put(name,
                new TopicMetadata(name, List.of(), new UUID(id.getMostSignificantBits(), id.getLeastSignificantBits()))));
        var cache = new MetadataCache();
        cache.update(MetadataSnapshot.of(byName, Map.of(), null));
        return cache;
    }

    /// RBAC and virtual topics as `KafkaGateway` runs them, with the gateway's metadata in `cache`.
    private static InterceptorPipeline gateway(RbacAuthorizer authorizer, VirtualTopicManager virtualTopics, MetadataCache cache) {
        return new InterceptorPipeline(List.of(
                new AuthorizationInterceptor(authorizer, virtualTopics, cache),
                new VirtualTopicInterceptor(virtualTopics, new FetchSessionRegistry(), cache,
                        () -> CompletableFuture.completedFuture(null))));
    }

    private static MetadataRequestData lookupOf(Uuid... topicIds) {
        var body = new MetadataRequestData();
        for (Uuid topicId : topicIds) {
            body.topics().add(new MetadataRequestData.MetadataRequestTopic().setName("").setTopicId(topicId));
        }
        return body;
    }

    /// Looks `topicIds` up through `gateway`, against a broker that has `brokerTopics`, and returns what the client gets.
    private static MetadataResponseData lookUp(InterceptorPipeline gateway, Map<Uuid, String> brokerTopics, Uuid... topicIds) {
        var ctx = context("alice");
        var request = lookupOf(topicIds);
        gateway.onRequest(ctx, metadataRequest(request));
        var answer = new MetadataResponseData();
        for (MetadataRequestData.MetadataRequestTopic asked : request.topics()) {
            String name = brokerTopics.get(asked.topicId());
            answer.topics().add(new MetadataResponseData.MetadataResponseTopic()
                    .setName(name)
                    .setTopicId(asked.topicId())
                    .setErrorCode(name == null ? Errors.UNKNOWN_TOPIC_ID.code() : Errors.NONE.code()));
        }
        gateway.onResponse(ctx, metadataResponse(answer));
        return answer;
    }

    private static Tuple unknown(Uuid topicId) {
        return tuple(topicId, null, Errors.UNKNOWN_TOPIC_ID.code());
    }

    private static Tuple found(Uuid topicId, String name) {
        return tuple(topicId, name, Errors.NONE.code());
    }

    private static List<Tuple> entries(MetadataResponseData response) {
        return response.topics().stream()
                .map(topic -> tuple(topic.topicId(), topic.name(), topic.errorCode()))
                .toList();
    }

    @Test
    void answersAVirtualTopicIdAndTheDeniedIdOfItsPhysicalTopicWithOneEntryEach() {
        // given
        var gateway = gateway(authorizer(topicAcl("orders-v2", AclOperation.DESCRIBE)), ordersVirtualTopics(),
                metadataKnowing(Map.of("crm.orders", CRM_ORDERS_ID)));
        var ordersV2Id = virtualId("orders-v2", CRM_ORDERS_ID);

        // when
        var response = lookUp(gateway, Map.of(CRM_ORDERS_ID, "crm.orders"), ordersV2Id, CRM_ORDERS_ID);

        // then
        assertThat(entries(response))
                .withFailMessage(() -> "Alice did not get 'orders-v2' and an unknown entry for the denied physical id, got %s"
                        .formatted(entries(response)))
                .containsExactly(unknown(CRM_ORDERS_ID), found(ordersV2Id, "orders-v2"));
    }

    @Test
    void answersVirtualAndPhysicalTopicIdAsUnknownToAVirtualTopicReaderWhileVirtualTopicsAreOff() {
        // given
        var gateway = new InterceptorPipeline(List.of(new AuthorizationInterceptor(
                authorizer(topicAcl("orders-v2", AclOperation.DESCRIBE)), ordersVirtualTopics(),
                metadataKnowing(Map.of("crm.orders", CRM_ORDERS_ID)))));
        var ordersV2Id = virtualId("orders-v2", CRM_ORDERS_ID);

        // when
        var response = lookUp(gateway, Map.of(CRM_ORDERS_ID, "crm.orders"), ordersV2Id, CRM_ORDERS_ID);

        // then
        assertThat(entries(response))
                .withFailMessage(() -> "Alice did not get both ids as unknown, got %s".formatted(entries(response)))
                .containsExactly(unknown(ordersV2Id), unknown(CRM_ORDERS_ID));
        assertThat(response.toString())
                .withFailMessage(() -> "Alice was not kept from seeing the name 'crm.orders': %s".formatted(response))
                .doesNotContain("crm.orders");
    }

    @Test
    void answersTheVirtualTopicIdOfATopicTheBrokerNoLongerHasAsUnknown() {
        // given
        var gateway = gateway(authorizer(topicAcl("orders-v2", AclOperation.DESCRIBE)), ordersVirtualTopics(),
                metadataKnowing(Map.of("crm.orders", CRM_ORDERS_ID)));
        var ordersV2Id = virtualId("orders-v2", CRM_ORDERS_ID);

        // when
        var response = lookUp(gateway, Map.of(), ordersV2Id);

        // then
        assertThat(entries(response))
                .withFailMessage(() -> "Alice did not get only an unknown entry for the id of 'orders-v2', got %s"
                        .formatted(entries(response)))
                .containsExactly(unknown(ordersV2Id));
    }

    @Test
    void answersEachVirtualTopicIdOfATopicTheBrokerNoLongerHasAsUnknown() {
        // given
        var gateway = gateway(
                authorizer(topicAcl("orders-eu", AclOperation.DESCRIBE), topicAcl("orders-us", AclOperation.DESCRIBE)),
                twoVirtualTopicsOnOrders(),
                metadataKnowing(Map.of("crm.orders", CRM_ORDERS_ID)));
        var euId = virtualId("orders-eu", CRM_ORDERS_ID);
        var usId = virtualId("orders-us", CRM_ORDERS_ID);

        // when
        var response = lookUp(gateway, Map.of(), euId, usId);

        // then
        assertThat(entries(response))
                .withFailMessage(() -> "Alice did not get one unknown entry for each virtual topic id, got %s"
                        .formatted(entries(response)))
                .containsExactly(unknown(euId), unknown(usId));
    }

    @Test
    void answersEveryUnknownTopicIdFirstInTheOrderAskedForWhateverMadeItUnknown() {
        // given
        var virtualTopics = new VirtualTopicManager(Map.of(
                "orders-v2", new VirtualTopicConfig("crm.orders"),
                "orders-secret", new VirtualTopicConfig("crm.orders"),
                "doomed", new VirtualTopicConfig("crm.doomed"),
                "payments", new VirtualTopicConfig("payments-v2")));
        var gateway = gateway(
                authorizer(
                        topicAcl("orders-v2", AclOperation.DESCRIBE),
                        topicAcl("doomed", AclOperation.DESCRIBE),
                        topicAcl("payments", AclOperation.DESCRIBE)),
                virtualTopics,
                metadataKnowing(Map.of("crm.orders", CRM_ORDERS_ID, "crm.doomed", DOOMED_ID)));
        var ordersV2Id = virtualId("orders-v2", CRM_ORDERS_ID);
        var deniedVirtualId = virtualId("orders-secret", CRM_ORDERS_ID);
        var deletedVirtualId = virtualId("doomed", DOOMED_ID);

        // when: the physical topic 'payments' is shadowed by the virtual topic of that name
        var response = lookUp(gateway,
                Map.of(CRM_ORDERS_ID, "crm.orders", PAYMENTS_ID, "payments", SALARIES_ID, "salaries"),
                ordersV2Id, PAYMENTS_ID, RANDOM_ID, deletedVirtualId, deniedVirtualId, SALARIES_ID);

        // then
        assertThat(entries(response))
                .withFailMessage(() -> "Alice did not get the unknown ids first, in the order asked for, got %s"
                        .formatted(entries(response)))
                .containsExactly(
                        unknown(PAYMENTS_ID),
                        unknown(RANDOM_ID),
                        unknown(deletedVirtualId),
                        unknown(deniedVirtualId),
                        unknown(SALARIES_ID),
                        found(ordersV2Id, "orders-v2"));
    }

    @Test
    void answersTheIdOfAPhysicalTopicNewToTheGatewayAsUnknownToAVirtualTopicReader() {
        // given
        var gateway = gateway(authorizer(topicAcl("late-eu", AclOperation.DESCRIBE)),
                new VirtualTopicManager(Map.of("late-eu", new VirtualTopicConfig("late.raw"))),
                new MetadataCache());

        // when
        var response = lookUp(gateway, Map.of(LATE_ID, "late.raw"), LATE_ID);

        // then
        assertThat(entries(response))
                .withFailMessage(() -> "Alice may describe only 'late-eu' but did not get an unknown entry, got %s"
                        .formatted(entries(response)))
                .containsExactly(unknown(LATE_ID));
    }

    @Test
    void answersNoNameAskedForNextToADeniedTopicId() {
        // given
        var gateway = gateway(authorizer(topicAcl("invoices", AclOperation.DESCRIBE)), ordersVirtualTopics(),
                metadataKnowing(Map.of("crm.orders", CRM_ORDERS_ID)));
        var ctx = context("alice");
        var request = lookupOf(virtualId("orders-v2", CRM_ORDERS_ID));
        request.topics().add(new MetadataRequestData.MetadataRequestTopic().setName("invoices"));

        // when
        gateway.onRequest(ctx, metadataRequest(request));

        // then
        assertThat(ctx.isShortCircuited())
                .withFailMessage("Alice's lookup with a denied id was not sent to the broker")
                .isFalse();
        assertThat(request.topics())
                .withFailMessage(() -> "The broker was not spared the denied id and the name next to it, it got %s"
                        .formatted(request.topics()))
                .isNotNull()
                .isEmpty();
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
