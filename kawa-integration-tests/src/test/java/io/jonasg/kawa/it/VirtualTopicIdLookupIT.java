package io.jonasg.kawa.it;

import io.jonasg.kawa.config.AclConfig;
import io.jonasg.kawa.config.AuthConfig;
import io.jonasg.kawa.config.GroupConfig;
import io.jonasg.kawa.config.RbacConfig;
import io.jonasg.kawa.config.ResourceConfig;
import io.jonasg.kawa.config.RoleConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicCollection;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.resource.ResourceType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static io.jonasg.kawa.it.TopicIdLookups.assertAnsweredAsUnknown;
import static io.jonasg.kawa.it.TopicIdLookups.assertGatewayIsOnlyBroker;
import static io.jonasg.kawa.it.TopicIdLookups.entry;
import static io.jonasg.kawa.it.TopicIdLookups.lookUp;
import static io.jonasg.kawa.it.TopicIdLookups.topicId;
import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

/// Looking topics up by id with Metadata v12 when virtual topics are involved, and the Metadata requests the Java
/// client never sends: an entry with both a name and an id, names next to ids, and an entry with neither. RBAC and
/// virtual topics are on, except in the tests that switch one of them off through the admin API and back on afterwards.
class VirtualTopicIdLookupIT extends AdminHTTPTestSupport {

    /// May DESCRIBE the virtual topics `orders.eu` and `late.eu` and the plain topic `invoices`, nothing else.
    private static final String EU_READER = "eu-reader";
    private static final String EU_PASSWORD = "eu-secret";
    /// May DESCRIBE the physical topic `orders-v2`, none of the virtual topics on it.
    private static final String PHYSICAL_READER = "physical-reader";
    private static final String PHYSICAL_PASSWORD = "physical-secret";

    private static final String ORDERS = "orders-v2";
    private static final String ORDERS_EU = "orders.eu";
    private static final String ORDERS_US = "orders.us";
    private static final String INVOICES = "invoices";
    private static final String SALARIES = "salaries";
    /// A physical topic, and also the name of a virtual topic on [#PAYMENTS_V2].
    private static final String PAYMENTS = "payments";
    private static final String PAYMENTS_V2 = "payments-v2";
    private static final String DOOMED = "doomed.eu";
    private static final String DOOMED_PHYSICAL = "doomed-v1";
    /// Not created before the test that needs it.
    private static final String LATE_PHYSICAL = "late-v1";
    private static final String LATE_EU = "late.eu";
    /// Neither a physical nor a virtual topic.
    private static final String MADE_UP = "made-up";

    @Override
    protected List<NewTopic> initialTopics() {
        return List.of(
                new NewTopic(ORDERS, 3, (short) 1),
                new NewTopic(INVOICES, 1, (short) 1),
                new NewTopic(SALARIES, 1, (short) 1),
                new NewTopic(PAYMENTS, 1, (short) 1),
                new NewTopic(PAYMENTS_V2, 1, (short) 1),
                new NewTopic(DOOMED_PHYSICAL, 1, (short) 1));
    }

    @Override
    protected Map<String, String> virtualTopics() {
        return Map.of(
                ORDERS_EU, ORDERS,
                ORDERS_US, ORDERS,
                PAYMENTS, PAYMENTS_V2,
                DOOMED, DOOMED_PHYSICAL,
                LATE_EU, LATE_PHYSICAL);
    }

    @Override
    protected AuthConfig authConfig() {
        return new AuthConfig(
                Set.of("PLAIN"),
                Map.of(
                        DEFAULT_PRINCIPAL, client("PLAIN", DEFAULT_PASSWORD),
                        EU_READER, client("PLAIN", EU_PASSWORD),
                        PHYSICAL_READER, client("PLAIN", PHYSICAL_PASSWORD)));
    }

    @Override
    protected RbacConfig rbacConfig() {
        return super.rbacConfig()
                .upsertRole("describe-eu", new RoleConfig(List.of(describe(ORDERS_EU), describe(LATE_EU), describe(INVOICES))))
                .upsertRole("describe-physical-orders", new RoleConfig(List.of(describe(ORDERS))))
                .upsertGroup("eu-readers", new GroupConfig(List.of(EU_READER), List.of("describe-eu")))
                .upsertGroup("physical-readers", new GroupConfig(List.of(PHYSICAL_READER), List.of("describe-physical-orders")));
    }

    @Test
    void describesVirtualTopicsByTheIdsTheyAreListedWith() throws Exception {
        // given
        var listings = gatewayAdmin.listTopics().namesToListings().get(30, TimeUnit.SECONDS);
        Uuid euId = listings.get(ORDERS_EU).topicId();
        Uuid usId = listings.get(ORDERS_US).topicId();

        // when / then
        eventually(() -> {
            var described = gatewayAdmin.describeTopics(TopicCollection.ofTopicIds(List.of(euId, usId))).allTopicIds();
            assertThat(described)
                    .withFailMessage(() -> "The client could not describe the virtual topics by the ids they are listed with: " + described)
                    .succeedsWithin(Duration.ofSeconds(10));
            Map<Uuid, TopicDescription> topics = described.get();
            assertThat(topics.values())
                    .extracting(TopicDescription::name, TopicDescription::topicId, topic -> topic.partitions().size())
                    .withFailMessage(() -> "The client was not given each virtual topic under its own name and id: " + topics)
                    .containsExactlyInAnyOrder(
                            tuple(ORDERS_EU, euId, 3),
                            tuple(ORDERS_US, usId, 3));
        });
    }

    @Test
    void answersAVirtualTopicIdWithThatVirtualTopicAlone() throws IOException {
        try (var connection = euReader()) {
            // given
            Uuid euId = listedId(connection, ORDERS_EU);

            // when / then
            eventually(() -> {
                MetadataResponseData response = lookUp(connection, euId);
                assertGatewayIsOnlyBroker(response);
                assertThat(response.topics())
                        .withFailMessage(() -> "The client did not get exactly one entry for the virtual topic id: " + response.topics())
                        .singleElement()
                        .satisfies(topic -> assertAnsweredWith(topic, ORDERS_EU, euId, 0, 1, 2));
            });
        }
    }

    @Test
    void answersEachVirtualTopicIdOfOnePhysicalTopicWithItsOwnEntry() throws IOException {
        // given
        Uuid euId = listedId(ORDERS_EU);
        Uuid usId = listedId(ORDERS_US);
        awaitResolvable(euId, ORDERS_EU);
        awaitResolvable(usId, ORDERS_US);

        // when
        MetadataResponseData both;
        MetadataResponseData one;
        try (var connection = RawKafkaConnection.authenticated(gatewayBootstrap)) {
            both = lookUp(connection, euId, usId);
            one = lookUp(connection, usId);
        }

        // then
        assertThat(both.topics())
                .withFailMessage(() -> "The client did not get exactly one entry per virtual topic id: " + both.topics())
                .hasSize(2);
        assertAnsweredWith(entry(both, euId), ORDERS_EU, euId, 0, 1, 2);
        assertAnsweredWith(entry(both, usId), ORDERS_US, usId, 0, 1, 2);
        assertThat(one.topics())
                .withFailMessage(() -> "The client asked for one virtual topic id and did not get just that one: " + one.topics())
                .singleElement()
                .satisfies(topic -> assertAnsweredWith(topic, ORDERS_US, usId, 0, 1, 2));
    }

    @Test
    void answersAPhysicalTopicIdWithThePhysicalTopicAlone() throws IOException {
        // given
        Uuid ordersId = topicId(ORDERS);

        // when
        MetadataResponseData response;
        try (var connection = physicalReader()) {
            response = lookUp(connection, ordersId);
        }

        // then
        assertThat(response.topics())
                .withFailMessage(() -> "The client did not get exactly the physical topic for its id: " + response.topics())
                .singleElement()
                .satisfies(topic -> assertAnsweredWith(topic, ORDERS, ordersId, 0, 1, 2));
    }

    @Test
    void answersAPhysicalAndAVirtualTopicIdWithAnEntryEach() throws IOException {
        // given
        Uuid ordersId = topicId(ORDERS);
        Uuid euId = listedId(ORDERS_EU);
        awaitResolvable(euId, ORDERS_EU);

        // when
        MetadataResponseData response;
        try (var connection = RawKafkaConnection.authenticated(gatewayBootstrap)) {
            response = lookUp(connection, ordersId, euId);
        }

        // then
        assertThat(response.topics())
                .withFailMessage(() -> "The client did not get exactly one entry per id it sent: " + response.topics())
                .hasSize(2);
        assertAnsweredWith(entry(response, ordersId), ORDERS, ordersId, 0, 1, 2);
        assertAnsweredWith(entry(response, euId), ORDERS_EU, euId, 0, 1, 2);
    }

    @Test
    void answersADeniedVirtualTopicIdLikeAnUnknownOne() throws IOException {
        // given
        Uuid usId = listedId(ORDERS_US);
        awaitResolvable(usId, ORDERS_US);

        // when / then
        try (var connection = euReader()) {
            assertAnsweredLikeARandomId(connection, usId);
        }
    }

    @Test
    void hidesAVirtualTopicIdFromAClientThatMayOnlyDescribeThePhysicalTopic() throws IOException {
        // given
        Uuid euId = listedId(ORDERS_EU);
        awaitResolvable(euId, ORDERS_EU);

        // when / then
        try (var connection = physicalReader()) {
            assertAnsweredLikeARandomId(connection, euId);
        }
    }

    @Test
    void hidesAPhysicalTopicIdFromAClientThatMayOnlyDescribeAVirtualTopicOnIt() throws IOException {
        // given
        Uuid ordersId = topicId(ORDERS);

        // when / then
        try (var connection = euReader()) {
            assertAnsweredLikeARandomId(connection, ordersId);
        }
    }

    @Test
    void hidesTheIdOfAJustCreatedPhysicalTopicFromAClientThatMayOnlyDescribeAVirtualTopicOnIt() throws Exception {
        try (var connection = euReader()) {
            // given
            brokerAdmin.createTopics(List.of(new NewTopic(LATE_PHYSICAL, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
            Uuid lateId = topicId(LATE_PHYSICAL);

            // when / then: looked up at once, so most likely before the gateway has learned the id
            assertAnsweredLikeARandomId(connection, lateId);
        }
    }

    @Test
    void answersEachIdOfARequestWithAllowedDeniedAndUnknownIds() throws IOException {
        // given
        Uuid ordersId = topicId(ORDERS);
        Uuid euId = listedId(ORDERS_EU);
        Uuid usId = listedId(ORDERS_US);
        Uuid unknownId = Uuid.randomUuid();
        awaitResolvable(euId, ORDERS_EU);
        awaitResolvable(usId, ORDERS_US);

        // when
        MetadataResponseData response;
        try (var connection = euReader()) {
            response = lookUp(connection, ordersId, usId, euId, unknownId);
        }

        // then
        assertThat(response.topics())
                .withFailMessage(() -> "The client did not get exactly one entry per id it sent: " + response.topics())
                .hasSize(4);
        assertAnsweredWith(entry(response, euId), ORDERS_EU, euId, 0, 1, 2);
        assertAnsweredAsUnknown(entry(response, ordersId), ordersId);
        assertAnsweredAsUnknown(entry(response, usId), usId);
        assertAnsweredAsUnknown(entry(response, unknownId), unknownId);
    }

    @Test
    void answersThePhysicalTopicIdAsUnknownWhenItsNameMeansAVirtualTopic() throws IOException {
        // given
        Uuid shadowedId = topicId(PAYMENTS);

        // when / then
        try (var connection = RawKafkaConnection.authenticated(gatewayBootstrap)) {
            assertAnsweredLikeARandomId(connection, shadowedId);
        }
    }

    @Test
    void answersTheVirtualTopicIdOfADeletedTopicAsUnknown() throws Exception {
        // given
        Uuid doomedId = listedId(DOOMED);
        awaitResolvable(doomedId, DOOMED);

        // when
        brokerAdmin.deleteTopics(List.of(DOOMED_PHYSICAL)).all().get(10, TimeUnit.SECONDS);
        eventually(() -> assertThat(brokerAdmin.listTopics().names().get())
                .withFailMessage(() -> "The broker still lists '" + DOOMED_PHYSICAL + "' after deleting it")
                .doesNotContain(DOOMED_PHYSICAL));

        // then: looked up once, right away, so that no answer carrying the physical id is retried away
        try (var connection = RawKafkaConnection.authenticated(gatewayBootstrap)) {
            assertAnsweredLikeARandomId(connection, doomedId);
        }
    }

    @Test
    void answersVirtualTopicIdsWhileRbacIsSwitchedOff() throws Exception {
        // given
        Uuid usId = listedId(ORDERS_US);
        switchModule("rbac", false);
        try (var connection = euReader()) {
            // when / then
            eventually(() -> assertThat(lookUp(connection, usId).topics())
                    .withFailMessage(() -> "The client was not given '" + ORDERS_US + "' for its id while RBAC was off")
                    .singleElement()
                    .satisfies(topic -> assertAnsweredWith(topic, ORDERS_US, usId, 0, 1, 2)));
        } finally {
            switchModule("rbac", true);
        }
    }

    @Test
    void answersAPhysicalTopicIdWhileRbacIsSwitchedOff() throws Exception {
        // given
        Uuid ordersId = topicId(ORDERS);
        switchModule("rbac", false);
        try (var connection = euReader()) {
            // when
            MetadataResponseData response = lookUp(connection, ordersId);

            // then
            assertThat(response.topics())
                    .withFailMessage(() -> "The client did not get exactly the physical topic for its id while RBAC was off: "
                            + response.topics())
                    .singleElement()
                    .satisfies(topic -> assertAnsweredWith(topic, ORDERS, ordersId, 0, 1, 2));
        } finally {
            switchModule("rbac", true);
        }
    }

    @Test
    void answersPlainTopicIdsByAccessWhileVirtualTopicsAreSwitchedOff() throws Exception {
        // given
        Uuid invoicesId = topicId(INVOICES);
        Uuid salariesId = topicId(SALARIES);
        switchModule("virtual-topics", false);
        try (var connection = euReader()) {
            // when
            MetadataResponseData allowed = lookUp(connection, invoicesId);

            // then
            assertThat(allowed.topics())
                    .withFailMessage(() -> "The client did not find the allowed topic by id while virtual topics were off: "
                            + allowed.topics())
                    .singleElement()
                    .satisfies(topic -> assertAnsweredWith(topic, INVOICES, invoicesId, 0));
            assertAnsweredLikeARandomId(connection, salariesId);
        } finally {
            switchModule("virtual-topics", true);
        }
    }

    @Test
    void answersAVirtualTopicIdAsUnknownWhileVirtualTopicsAreSwitchedOff() throws Exception {
        // given
        Uuid euId = listedId(ORDERS_EU);
        awaitResolvable(euId, ORDERS_EU);
        switchModule("virtual-topics", false);
        try (var connection = RawKafkaConnection.authenticated(gatewayBootstrap)) {
            // when / then
            assertAnsweredLikeARandomId(connection, euId);
        } finally {
            switchModule("virtual-topics", true);
        }
    }

    @Test
    void hidesAPhysicalTopicIdFromAVirtualTopicReaderWhileVirtualTopicsAreSwitchedOff() throws Exception {
        // given
        Uuid ordersId = topicId(ORDERS);
        switchModule("virtual-topics", false);
        try (var connection = euReader()) {
            // when / then
            assertAnsweredLikeARandomId(connection, ordersId);
        } finally {
            switchModule("virtual-topics", true);
        }
    }

    @Test
    void findsAPhysicalTopicByIdWhileRbacAndVirtualTopicsAreSwitchedOff() throws Exception {
        // given
        Uuid ordersId = topicId(ORDERS);
        try {
            switchModule("rbac", false);
            switchModule("virtual-topics", false);

            // when
            MetadataResponseData response;
            try (var connection = euReader()) {
                response = lookUp(connection, ordersId);
            }

            // then
            assertThat(response.topics())
                    .withFailMessage(() -> "The client did not find the topic by id while both modules were off: " + response.topics())
                    .singleElement()
                    .satisfies(topic -> assertAnsweredWith(topic, ORDERS, ordersId, 0, 1, 2));
        } finally {
            switchModule("virtual-topics", true);
            switchModule("rbac", true);
        }
    }

    @Test
    void answersAnAllowedNameWithADeniedPhysicalTopicIdLikeARandomId() throws IOException {
        // given
        Uuid salariesId = topicId(SALARIES);

        // when / then
        try (var connection = euReader()) {
            assertAnsweredLikeARandomId(connection, INVOICES, salariesId);
            MetadataResponseData response = ask(connection, byNameAndId(INVOICES, salariesId));
            assertThat(response.toString())
                    .withFailMessage(() -> "The client was not kept from seeing the name '" + SALARIES + "': " + response)
                    .doesNotContain(SALARIES);
        }
    }

    @Test
    void answersAnAllowedNameWithADeniedVirtualTopicIdLikeARandomId() throws IOException {
        // given
        Uuid usId = listedId(ORDERS_US);
        awaitResolvable(usId, ORDERS_US);

        // when / then
        try (var connection = euReader()) {
            assertAnsweredLikeARandomId(connection, ORDERS_EU, usId);
            MetadataResponseData response = ask(connection, byNameAndId(ORDERS_EU, usId));
            assertThat(response.toString())
                    .withFailMessage(() -> "The client was not kept from seeing the names '" + ORDERS_US + "' and '" + ORDERS + "': "
                            + response)
                    .doesNotContain(ORDERS_US, ORDERS);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {SALARIES, MADE_UP})
    void answersAnAllowedPhysicalTopicIdWhateverNameComesWithIt(String name) throws IOException {
        // given
        Uuid invoicesId = topicId(INVOICES);

        // when
        MetadataResponseData response;
        try (var connection = euReader()) {
            response = ask(connection, byNameAndId(name, invoicesId));
        }

        // then
        assertThat(response.topics())
                .withFailMessage(() -> "The client did not get just '" + INVOICES + "' for its id sent with '" + name + "': "
                        + response.topics())
                .singleElement()
                .satisfies(topic -> assertAnsweredWith(topic, INVOICES, invoicesId, 0));
    }

    @ParameterizedTest
    @ValueSource(strings = {SALARIES, MADE_UP})
    void answersAnAllowedVirtualTopicIdWhateverNameComesWithIt(String name) throws IOException {
        // given
        Uuid euId = listedId(ORDERS_EU);
        awaitResolvable(euId, ORDERS_EU);

        // when
        MetadataResponseData response;
        try (var connection = euReader()) {
            response = ask(connection, byNameAndId(name, euId));
        }

        // then
        assertThat(response.topics())
                .withFailMessage(() -> "The client did not get just '" + ORDERS_EU + "' for its id sent with '" + name + "': "
                        + response.topics())
                .singleElement()
                .satisfies(topic -> assertAnsweredWith(topic, ORDERS_EU, euId, 0, 1, 2));
    }

    @ParameterizedTest
    @ValueSource(strings = {ORDERS_EU, SALARIES, ORDERS_US, MADE_UP})
    void answersOnlyTheIdsOfARequestThatAlsoAsksByName(String name) throws IOException {
        // given
        Uuid invoicesId = topicId(INVOICES);
        Uuid salariesId = topicId(SALARIES);
        Uuid unknownId = Uuid.randomUuid();

        // when
        MetadataResponseData response;
        try (var connection = euReader()) {
            response = ask(connection, byId(invoicesId), byId(salariesId), byId(unknownId), byName(name));
        }

        // then
        assertThat(response.topics())
                .extracting(MetadataResponseData.MetadataResponseTopic::topicId)
                .withFailMessage(() -> "The client did not get one entry per id and none for the name '" + name + "': " + response.topics())
                .containsExactlyInAnyOrder(invoicesId, salariesId, unknownId);
        assertAnsweredWith(entry(response, invoicesId), INVOICES, invoicesId, 0);
        assertAnsweredAsUnknown(entry(response, salariesId), salariesId);
        assertAnsweredAsUnknown(entry(response, unknownId), unknownId);
    }

    @ParameterizedTest
    @ValueSource(strings = {ORDERS_EU, SALARIES, MADE_UP})
    void answersOnlyTheDeniedVirtualTopicIdOfARequestThatAlsoAsksByName(String name) throws IOException {
        // given
        Uuid usId = listedId(ORDERS_US);
        awaitResolvable(usId, ORDERS_US);

        // when
        MetadataResponseData response;
        try (var connection = euReader()) {
            response = ask(connection, byId(usId), byName(name));
        }

        // then
        assertThat(response.topics())
                .withFailMessage(() -> "The client did not get an entry for its id only, and none for the name '" + name + "': "
                        + response.topics())
                .singleElement()
                .satisfies(topic -> assertAnsweredAsUnknown(topic, usId));
    }

    @ParameterizedTest
    @NullAndEmptySource
    void answersAnEntryWithoutNameOrIdWithInvalidTopic(String noName) throws IOException {
        // when
        MetadataResponseData response;
        try (var connection = euReader()) {
            response = ask(connection, byName(noName));
        }

        // then
        assertThat(response.topics())
                .extracting(topic -> Errors.forCode(topic.errorCode()), topic -> Objects.toString(topic.name(), ""),
                        MetadataResponseData.MetadataResponseTopic::topicId, topic -> topic.partitions().size())
                .withFailMessage(() -> "The client did not get INVALID_TOPIC_EXCEPTION for an entry without name or id: "
                        + response.topics())
                .containsExactly(tuple(Errors.INVALID_TOPIC_EXCEPTION, "", Uuid.ZERO_UUID, 0));
    }

    @ParameterizedTest
    @NullAndEmptySource
    void answersTheNextRequestAfterAnEntryWithoutNameOrId(String noName) throws IOException {
        // given
        Uuid invoicesId = topicId(INVOICES);

        try (var connection = euReader()) {
            ask(connection, byName(noName));

            // when
            MetadataResponseData next = lookUp(connection, invoicesId);

            // then
            assertThat(next.topics())
                    .withFailMessage(() -> "The client did not get an answer to its next request on the connection: " + next.topics())
                    .singleElement()
                    .satisfies(topic -> assertAnsweredWith(topic, INVOICES, invoicesId, 0));
        }
    }

    @ParameterizedTest
    @NullAndEmptySource
    void answersTheNamesAskedForNextToAnEntryWithoutNameOrId(String noName) throws IOException {
        // when
        MetadataResponseData response;
        try (var connection = euReader()) {
            response = ask(connection, byName(noName), byName(INVOICES), byName(SALARIES));
        }

        // then
        assertThat(response.topics())
                .extracting(topic -> Objects.toString(topic.name(), ""), topic -> Errors.forCode(topic.errorCode()))
                .withFailMessage(() -> "The client did not get an answer for each name and for the entry without one: "
                        + response.topics())
                .containsExactlyInAnyOrder(
                        tuple("", Errors.INVALID_TOPIC_EXCEPTION),
                        tuple(INVOICES, Errors.NONE),
                        tuple(SALARIES, Errors.UNKNOWN_TOPIC_OR_PARTITION));
    }

    @ParameterizedTest
    @NullAndEmptySource
    void answersAnEntryWithoutNameOrIdNextToADeniedName(String noName) throws IOException {
        // when
        MetadataResponseData response;
        try (var connection = euReader()) {
            response = ask(connection, byName(noName), byName(SALARIES));
        }

        // then
        assertThat(response.topics())
                .extracting(topic -> Objects.toString(topic.name(), ""), topic -> Errors.forCode(topic.errorCode()))
                .withFailMessage(() -> "The client did not get an answer for both the denied name and the entry without one: "
                        + response.topics())
                .containsExactlyInAnyOrder(
                        tuple("", Errors.INVALID_TOPIC_EXCEPTION),
                        tuple(SALARIES, Errors.UNKNOWN_TOPIC_OR_PARTITION));
    }

    @ParameterizedTest
    @NullAndEmptySource
    void answersOnlyTheIdAskedForNextToAnEntryWithoutNameOrId(String noName) throws IOException {
        // given
        Uuid invoicesId = topicId(INVOICES);

        // when
        MetadataResponseData response;
        try (var connection = euReader()) {
            response = ask(connection, byName(noName), byId(invoicesId));
        }

        // then
        assertThat(response.topics())
                .withFailMessage(() -> "The client did not get exactly one entry, the one for the id: " + response.topics())
                .singleElement()
                .satisfies(topic -> assertAnsweredWith(topic, INVOICES, invoicesId, 0));
    }

    @ParameterizedTest
    @NullAndEmptySource
    void answersOnlyTheDeniedVirtualTopicIdNextToAnEntryWithoutNameOrId(String noName) throws IOException {
        // given
        Uuid usId = listedId(ORDERS_US);
        awaitResolvable(usId, ORDERS_US);

        // when
        MetadataResponseData response;
        try (var connection = euReader()) {
            response = ask(connection, byName(noName), byId(usId));
        }

        // then
        assertThat(response.topics())
                .withFailMessage(() -> "The client did not get exactly one entry, the one for the denied id: " + response.topics())
                .singleElement()
                .satisfies(topic -> assertAnsweredAsUnknown(topic, usId));
    }

    @ParameterizedTest
    @ValueSource(shorts = {10, 11})
    void answersAnEntryWithoutNameOrIdUnderAnEmptyNameBeforeVersion12(short version) throws IOException {
        try (var connection = euReader()) {
            // when
            MetadataResponseData response = ask(connection, version, byName(null));

            // then
            assertThat(response.topics())
                    .withFailMessage(() -> "The client did not get one error entry with an empty name: " + response.topics())
                    .singleElement()
                    .satisfies(topic -> {
                        assertThat(topic.name())
                                .withFailMessage(() -> "The client was not answered under an empty name: " + topic)
                                .isEmpty();
                        assertThat(Errors.forCode(topic.errorCode()))
                                .withFailMessage(() -> "The client was not answered with an error: " + topic)
                                .isNotEqualTo(Errors.NONE);
                    });
            MetadataResponseData next = ask(connection, version, byName(INVOICES));
            assertThat(next.topics())
                    .extracting(MetadataResponseData.MetadataResponseTopic::name)
                    .withFailMessage(() -> "The client did not get an answer to its next request on the connection: " + next.topics())
                    .containsExactly(INVOICES);
        }
    }

    @ParameterizedTest
    @NullAndEmptySource
    void answersAnEntryWithoutNameOrIdWhileRbacIsSwitchedOff(String noName) throws Exception {
        // given
        switchModule("rbac", false);
        try {
            // when / then
            assertAnsweredAndConnectionKeptOpen(noName);
        } finally {
            switchModule("rbac", true);
        }
    }

    @ParameterizedTest
    @NullAndEmptySource
    void answersAnEntryWithoutNameOrIdWhileRbacAndVirtualTopicsAreSwitchedOff(String noName) throws Exception {
        // given
        try {
            switchModule("rbac", false);
            switchModule("virtual-topics", false);

            // when / then
            assertAnsweredAndConnectionKeptOpen(noName);
        } finally {
            switchModule("virtual-topics", true);
            switchModule("rbac", true);
        }
    }

    private static AclConfig describe(String topic) {
        return new AclConfig(new ResourceConfig(ResourceType.TOPIC, topic), AclOperation.DESCRIBE);
    }

    private static RawKafkaConnection euReader() throws IOException {
        return RawKafkaConnection.authenticated(gatewayBootstrap, EU_READER, EU_PASSWORD);
    }

    private static RawKafkaConnection physicalReader() throws IOException {
        return RawKafkaConnection.authenticated(gatewayBootstrap, PHYSICAL_READER, PHYSICAL_PASSWORD);
    }

    private static Uuid listedId(String topic) throws IOException {
        try (var connection = RawKafkaConnection.authenticated(gatewayBootstrap)) {
            return listedId(connection, topic);
        }
    }

    /// The id the client is given for `topic` when it lists all topics.
    private static Uuid listedId(RawKafkaConnection connection, String topic) {
        var request = new MetadataRequest.Builder(new MetadataRequestData()
                .setTopics(null)
                .setAllowAutoTopicCreation(false))
                .build((short) 12);
        var ids = new Uuid[1];
        eventually(() -> {
            MetadataResponseData response = ((MetadataResponse) connection.send(request)).data();
            var listed = response.topics().stream().filter(entry -> topic.equals(entry.name())).findFirst();
            assertThat(listed)
                    .withFailMessage(() -> "The client was never listed '" + topic + "': " + response.topics())
                    .isPresent();
            ids[0] = listed.get().topicId();
        });
        return ids[0];
    }

    /// Waits until a client that may see everything can look `topic` up by `topicId`: the gateway knows a virtual
    /// topic's id only after a metadata refresh, and an id it does not know would pass a check for a hidden one.
    private static void awaitResolvable(Uuid topicId, String topic) throws IOException {
        try (var connection = RawKafkaConnection.authenticated(gatewayBootstrap)) {
            eventually(() -> {
                MetadataResponseData response = lookUp(connection, topicId);
                assertThat(response.topics())
                        .extracting(MetadataResponseData.MetadataResponseTopic::name)
                        .withFailMessage(() -> "A client that may see '" + topic + "' never found it by its id: " + response.topics())
                        .containsExactly(topic);
            });
        }
    }

    private static MetadataRequestData.MetadataRequestTopic byName(String name) {
        return new MetadataRequestData.MetadataRequestTopic().setName(name);
    }

    /// An entry as the Java client writes it for an id: with an empty name.
    private static MetadataRequestData.MetadataRequestTopic byId(Uuid topicId) {
        return byNameAndId("", topicId);
    }

    private static MetadataRequestData.MetadataRequestTopic byNameAndId(String name, Uuid topicId) {
        return byName(name).setTopicId(topicId);
    }

    private static MetadataResponseData ask(RawKafkaConnection connection, MetadataRequestData.MetadataRequestTopic... topics)
            throws IOException {
        return ask(connection, (short) 12, topics);
    }

    /// Sends the entries as they are. The request is not made with [MetadataRequest.Builder], which refuses a null
    /// name before v12, although the wire format of v10 and v11 carries one.
    private static MetadataResponseData ask(RawKafkaConnection connection, short version,
            MetadataRequestData.MetadataRequestTopic... topics) throws IOException {
        var data = new MetadataRequestData()
                .setTopics(List.of(topics))
                .setAllowAutoTopicCreation(false);
        return ((MetadataResponse) connection.send(new MetadataRequest(data, version))).data();
    }

    /// A request whose only entry has neither a name nor an id gets an entry back, and the next request is answered.
    private static void assertAnsweredAndConnectionKeptOpen(String noName) throws IOException {
        Uuid invoicesId = topicId(INVOICES);
        try (var connection = euReader()) {
            MetadataResponseData response = ask(connection, byName(noName));
            assertThat(response.topics())
                    .withFailMessage(() -> "The client got no entry for an entry without name or id: " + response)
                    .isNotEmpty();
            MetadataResponseData next = lookUp(connection, invoicesId);
            assertThat(next.topics())
                    .extracting(MetadataResponseData.MetadataResponseTopic::name)
                    .withFailMessage(() -> "The client did not get an answer to its next request on the connection: " + next.topics())
                    .containsExactly(INVOICES);
        }
    }

    private static void assertAnsweredWith(MetadataResponseData.MetadataResponseTopic topic, String name, Uuid sentId,
            Integer... partitions) {
        assertThat(Errors.forCode(topic.errorCode()))
                .withFailMessage(() -> "The client was not answered without an error for '" + name + "': " + topic)
                .isEqualTo(Errors.NONE);
        assertThat(topic.name())
                .withFailMessage(() -> "The client was not given the name '" + name + "': " + topic)
                .isEqualTo(name);
        assertThat(topic.topicId())
                .withFailMessage(() -> "The client did not get back the topic id it sent, " + sentId + ": " + topic)
                .isEqualTo(sentId);
        assertThat(topic.partitions())
                .extracting(MetadataResponseData.MetadataResponsePartition::partitionIndex)
                .withFailMessage(() -> "The client was not given the partitions " + Arrays.toString(partitions) + ": " + topic)
                .containsExactlyInAnyOrder(partitions);
    }

    /// The whole response for `topicId` is the one for a random id, apart from the id itself.
    private static void assertAnsweredLikeARandomId(RawKafkaConnection connection, Uuid topicId) throws IOException {
        assertAnsweredLikeARandomId(connection, "", topicId);
    }

    /// As [#assertAnsweredLikeARandomId(RawKafkaConnection, Uuid)], with `name` sent along with both ids.
    private static void assertAnsweredLikeARandomId(RawKafkaConnection connection, String name, Uuid topicId) throws IOException {
        MetadataResponseData response = ask(connection, byNameAndId(name, topicId));
        MetadataResponseData random = ask(connection, byNameAndId(name, Uuid.randomUuid()));
        assertThat(response.topics())
                .withFailMessage(() -> "The client did not get exactly one entry for the id " + topicId + ": " + response.topics())
                .singleElement()
                .satisfies(topic -> assertAnsweredAsUnknown(topic, topicId));
        assertGatewayIsOnlyBroker(response);
        MetadataResponseData expected = random.duplicate();
        expected.topics().forEach(topic -> topic.setTopicId(topicId));
        assertThat(response)
                .withFailMessage(() -> "The client can tell " + topicId + " from a random id. Got: " + response + ", random: " + random)
                .isEqualTo(expected);
    }

    private void switchModule(String module, boolean enabled) throws Exception {
        var response = httpExec(reqBuilder("/modules/" + module + "?consistency=applied")
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString("{\"enabled\":" + enabled + "}"))
                .build());
        assertThat(response).hasStatusCode(200);
    }
}
