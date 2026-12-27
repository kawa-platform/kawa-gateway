package io.jonasg.kawa.dataflows;

import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static io.jonasg.kawa.dataflows.FlowHarness.topic;
import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

class FlowInterceptorGroupTest {

    private final FlowHarness flows = new FlowHarness();
    private final FlowHarness.Connection fetcher = flows.connection("analytics", "analytics-svc", "10.0.0.2");
    private final FlowHarness.Connection coordinator = flows.connection("analytics", "analytics-svc", "10.0.0.2");

    private void fetch(FlowHarness.Connection connection, String name, int records) {
        connection.fetch(List.of(name), topic(name, Records.of(records)));
    }

    private void assertReads(org.assertj.core.groups.Tuple... expected) {
        assertThat(flows.capture.snapshot())
                .extracting(FlowEdge::topic, FlowEdge::group)
                .containsExactlyInAnyOrder(expected);
    }

    @Test
    void namesTheGroupThatCommitsOffsets() {
        // given
        coordinator.offsetCommit("analytics", "orders");

        // when
        fetch(fetcher, "orders", 3);

        // then
        assertReads(tuple("orders", "analytics"));
    }

    @Test
    void namesTheGroupThatFetchesItsOffsets() {
        // given
        coordinator.offsetFetch("analytics", "orders");

        // when
        fetch(fetcher, "orders", 3);

        // then
        assertReads(tuple("orders", "analytics"));
    }

    @Test
    void namesTheGroupOfAClassicConsumerThatJoinsAndSyncs() {
        // given
        coordinator.joinGroup("analytics", "orders");
        coordinator.syncGroup("analytics");

        // when
        fetch(fetcher, "orders", 3);

        // then
        assertReads(tuple("orders", "analytics"));
    }

    @Test
    void namesTheGroupOfAConsumerThatOnlySyncs() {
        // given
        coordinator.syncGroup("analytics");

        // when
        fetch(fetcher, "orders", 3);

        // then
        assertReads(tuple("orders", "analytics"));
    }

    @Test
    void namesTheGroupOfAConsumerHeartbeating() {
        // given: later heartbeats leave the unchanged subscription out
        coordinator.heartbeat("analytics", List.of("orders"));
        coordinator.heartbeat("analytics", null);

        // when
        fetch(fetcher, "orders", 3);

        // then
        assertReads(tuple("orders", "analytics"));
    }

    @Test
    void namesTheGroupOfAClassicConsumerThatOnlyHeartbeats() {
        // given: a restarted gateway, which a consumer that never rejoins only sends heartbeats and fetches
        coordinator.classicHeartbeat("stock-keeper");

        // when
        fetch(fetcher, "inventory.delivery.received", 3);

        // then
        assertReads(tuple("inventory.delivery.received", "stock-keeper"));
    }

    @Test
    void namesTheGroupOfAHeartbeatForRecordsFetchedBeforeIt() {
        // given
        fetch(fetcher, "inventory.delivery.received", 3);

        // when
        coordinator.classicHeartbeat("stock-keeper");

        // then
        assertReads(tuple("inventory.delivery.received", "stock-keeper"));
    }

    @ParameterizedTest
    @EnumSource(names = {"UNKNOWN_MEMBER_ID", "REBALANCE_IN_PROGRESS"})
    void namesNoGroupOfARefusedHeartbeat(Errors error) {
        // given
        coordinator.classicHeartbeat(error, "stock-keeper");

        // when
        fetch(fetcher, "inventory.delivery.received", 3);

        // then
        assertReads(tuple("inventory.delivery.received", null));
    }

    @Test
    void createsNoEdgeForGroupRequestsAlone() {
        // when
        coordinator.joinGroup("analytics", "orders");
        coordinator.offsetCommit("analytics", "orders");
        coordinator.heartbeat("analytics", List.of("orders"));

        // then
        assertThat(flows.capture.snapshot())
                .withFailMessage(() -> "a group request was counted as traffic: " + flows.capture.snapshot())
                .isEmpty();
    }

    @Test
    void namesNoGroupForAConsumerWithoutOne() {
        // when
        fetch(fetcher, "orders", 3);

        // then
        assertReads(tuple("orders", null));
    }

    @Test
    void namesTheGroupForRecordsFetchedBeforeItWasKnown() {
        // given
        fetch(fetcher, "orders", 3);

        // when
        coordinator.offsetCommit("analytics", "orders");
        fetch(fetcher, "orders", 2);

        // then
        assertReads(tuple("orders", "analytics"));
    }

    @Test
    void namesTheGroupLearnedOnAnotherThreadThanTheFetches() throws Exception {
        // given
        try (ExecutorService other = Executors.newSingleThreadExecutor()) {
            CompletableFuture.runAsync(() -> coordinator.offsetCommit("analytics", "orders"), other).get();
        }

        // when
        fetch(fetcher, "orders", 3);

        // then
        assertReads(tuple("orders", "analytics"));
    }

    @Test
    void namesNoGroupLearnedUnderAnotherInstanceSuffixOfTheClientId() {
        // given
        flows.connection("analytics", "analytics-svc-1", "10.0.0.2").offsetCommit("analytics", "orders");

        // when
        fetch(flows.connection("analytics", "analytics-svc-2", "10.0.0.2"), "orders", 3);

        // then
        assertReads(tuple("orders", null));
    }

    @Test
    void namesNoGroupOfAnotherPrincipalClientIdOrHost() {
        // given
        flows.connection("billing", "analytics-svc", "10.0.0.2").offsetCommit("other-principal", "orders");
        flows.connection("analytics", "reporting-svc", "10.0.0.2").offsetCommit("other-client-id", "orders");
        flows.connection("analytics", "analytics-svc", "10.0.0.9").offsetCommit("other-host", "orders");

        // when
        fetch(fetcher, "orders", 3);

        // then
        assertReads(tuple("orders", null));
    }

    @Test
    void namesForEachTopicTheGroupThatCommitsIt() {
        // given
        coordinator.offsetCommit("analytics", "orders");
        coordinator.offsetCommit("analytics-replay", "payments");

        // when
        fetch(fetcher, "orders", 3);
        fetch(fetcher, "payments", 2);

        // then
        assertReads(tuple("orders", "analytics"), tuple("payments", "analytics-replay"));
    }

    @Test
    void namesForEachTopicTheGroupThatSubscribesToIt() {
        // given
        coordinator.joinGroup("analytics", "orders");
        coordinator.heartbeat("analytics-replay", List.of("payments"));

        // when
        fetch(fetcher, "orders", 3);
        fetch(fetcher, "payments", 2);

        // then
        assertReads(tuple("orders", "analytics"), tuple("payments", "analytics-replay"));
    }

    @Test
    void namesTheGroupThatCommitsTheVirtualTopicTheClientFetches() {
        // given
        coordinator.offsetCommit("analytics", "eu.orders");
        coordinator.offsetCommit("analytics-replay", "payments");

        // when
        fetcher.fetch(List.of("eu.orders"), topic("orders", Records.of(3)));

        // then
        assertReads(tuple("eu.orders", "analytics"));
    }

    @Test
    void hasOneReadEdgePerGroupReadingTheSameTopic() {
        // given: two instances of one application, told apart by their client id
        var live = flows.connection("analytics", "analytics-svc-1", "10.0.0.2");
        var replay = flows.connection("analytics", "analytics-svc-2", "10.0.0.2");
        live.offsetCommit("analytics", "orders");
        replay.offsetCommit("analytics-replay", "orders");

        // when
        fetch(live, "orders", 3);
        fetch(replay, "orders", 2);

        // then
        assertThat(flows.capture.snapshot())
                .extracting(FlowEdge::application, FlowEdge::topic, FlowEdge::group)
                .containsExactlyInAnyOrder(
                        tuple("analytics-svc", "orders", "analytics"),
                        tuple("analytics-svc", "orders", "analytics-replay"));
    }

    @Test
    void namesAnUnidentifiedClientAfterItsGroup() {
        // given: the Java client's default client id
        var consumer = flows.connection("analytics", "consumer-analytics-1", "10.0.0.2");
        consumer.offsetCommit("analytics", "orders");

        // when
        fetch(consumer, "orders", 3);

        // then
        assertThat(flows.capture.snapshot()).singleElement().satisfies(edge -> {
            assertThat(edge.application()).isEqualTo("analytics");
            assertThat(edge.group()).isEqualTo("analytics");
            assertThat(edge.unidentified()).isFalse();
        });
    }

    @Test
    void namesAClientWithAnEmptyClientIdAfterItsGroup() {
        // given
        var consumer = flows.connection("analytics", "", "10.0.0.2");
        consumer.offsetCommit("analytics", "orders");

        // when
        fetch(consumer, "orders", 3);

        // then
        assertThat(flows.capture.snapshot()).singleElement()
                .extracting(FlowEdge::application)
                .isEqualTo("analytics");
    }

    @Test
    void namesAnUnidentifiedClientAfterAGroupLearnedAfterItsFetches() {
        // given
        var consumer = flows.connection("analytics", "consumer-analytics-1", "10.0.0.2");
        fetch(consumer, "orders", 3);

        // when
        consumer.offsetCommit("analytics", "orders");

        // then
        assertThat(flows.capture.snapshot()).singleElement()
                .extracting(FlowEdge::application)
                .isEqualTo("analytics");
    }

    @Test
    void leavesAClientWithoutAGroupUnidentified() {
        // when
        fetch(flows.connection("analytics", "consumer-analytics-1", "10.0.0.2"), "orders", 3);

        // then
        assertThat(flows.capture.snapshot()).singleElement()
                .extracting(FlowEdge::unidentified)
                .isEqualTo(true);
    }

    @Test
    void namesNoGroupOfARefusedOffsetCommit() {
        // given
        coordinator.offsetCommit(Errors.UNKNOWN_MEMBER_ID, "analytics", "orders");

        // when
        fetch(fetcher, "orders", 3);

        // then
        assertReads(tuple("orders", null));
    }

    @Test
    void namesNoGroupOfARefusedJoin() {
        // given
        coordinator.joinGroup(Errors.INCONSISTENT_GROUP_PROTOCOL, "analytics", "orders");

        // when
        fetch(fetcher, "orders", 3);

        // then
        assertReads(tuple("orders", null));
    }

    @Test
    void namesAGroupSubscribedByRegexForTopicsNoOtherGroupNames() {
        // given
        coordinator.offsetCommit("analytics", "payments");
        coordinator.heartbeatByRegex("analytics-regex", "ord.*");

        // when
        fetch(fetcher, "orders", 3);
        fetch(fetcher, "payments", 2);

        // then
        assertReads(tuple("orders", "analytics-regex"), tuple("payments", "analytics"));
    }

    @Test
    void namesNoGroupOnAWriteEdge() {
        // given
        coordinator.offsetCommit("analytics", "orders");

        // when
        fetcher.produce(topic("orders", Records.of(1)));

        // then
        assertThat(flows.capture.snapshot()).singleElement()
                .extracting(FlowEdge::group)
                .isNull();
    }
}
