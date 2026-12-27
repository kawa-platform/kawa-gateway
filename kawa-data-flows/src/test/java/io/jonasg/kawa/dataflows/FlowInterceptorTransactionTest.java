package io.jonasg.kawa.dataflows;

import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;

import static io.jonasg.kawa.dataflows.FlowHarness.topic;
import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static io.jonasg.kawa.test.KawaAssertions.tuple;

/// Exact lineage from transactions: on a commit, every topic whose offsets were committed in the transaction
/// leads to every topic written in it.
class FlowInterceptorTransactionTest {

    /// As many open transactions as the gateway counts cells and remembers clients.
    private static final int CAP = 50_000;

    private final FlowHarness flows = new FlowHarness();
    private final FlowHarness.Connection producer = flows.connection("billing", "billing", "10.0.0.1");

    @Test
    void recordsLineageFromTheCommittedOffsetsToTheTopicsWritten() {
        // given
        producer.addPartitionsToTxn("tx-1", "invoices");
        producer.transactionalProduce("tx-1", topic("invoices", Records.of(2)));
        producer.txnOffsetCommit("tx-1", "billing", "orders");

        // when
        producer.commit("tx-1");

        // then
        assertThat(lineage()).containsExactly(new FlowEdge(FlowEdgeKind.LINEAGE, "default", "billing", "billing",
                "orders", "invoices", null, "orders", Instant.ofEpochMilli(flows.millis.get()),
                Set.of("billing"), 1));
        assertThat(flows.capture.snapshot())
                .filteredOn(edge -> edge.kind() == FlowEdgeKind.WRITES)
                .extracting(FlowEdge::topic)
                .containsExactly("invoices");
        assertThat(flows.captureErrors()).isZero();
    }

    /// Transaction version 2: the client does not send AddPartitionsToTxn.
    @Test
    void recordsLineageWithoutAddPartitionsToTxn() {
        // given
        producer.transactionalProduce("tx-1", topic("invoices", Records.of(1)));
        producer.txnOffsetCommit("tx-1", "billing", "orders");

        // when
        producer.commit("tx-1");

        // then
        assertThat(lineage()).extracting(FlowEdge::topic, FlowEdge::to).containsExactly(tuple("orders", "invoices"));
    }

    @Test
    void takesTheTopicsAddedToTheTransactionAsWritten() {
        // given
        producer.addPartitionsToTxn("tx-1", "invoices");
        producer.txnOffsetCommit("tx-1", "billing", "orders");

        // when
        producer.commit("tx-1");

        // then
        assertThat(lineage()).extracting(FlowEdge::topic, FlowEdge::to).containsExactly(tuple("orders", "invoices"));
    }

    @Test
    void pairsEveryCommittedTopicWithEveryWrittenTopic() {
        // given
        producer.transactionalProduce("tx-1", topic("invoices", Records.of(1)), topic("audit", Records.of(1)));
        producer.txnOffsetCommit("tx-1", "billing", "orders");
        producer.txnOffsetCommit("tx-1", "billing", "payments");

        // when
        producer.commit("tx-1");

        // then
        assertThat(lineage()).extracting(FlowEdge::topic, FlowEdge::to).containsExactlyInAnyOrder(
                tuple("orders", "invoices"), tuple("orders", "audit"),
                tuple("payments", "invoices"), tuple("payments", "audit"));
    }

    @Test
    void recordsNothingBeforeTheCommit() {
        // when
        producer.transactionalProduce("tx-1", topic("invoices", Records.of(1)));
        producer.txnOffsetCommit("tx-1", "billing", "orders");

        // then
        assertThat(lineage()).isEmpty();
    }

    @Test
    void recordsNoLineageForATransactionWithoutOffsets() {
        // given
        producer.addPartitionsToTxn("tx-1", "invoices");
        producer.transactionalProduce("tx-1", topic("invoices", Records.of(1)));

        // when
        producer.commit("tx-1");

        // then
        assertThat(flows.capture.snapshot()).extracting(FlowEdge::kind).containsExactly(FlowEdgeKind.WRITES);
    }

    @Test
    void recordsNoLineageForAnAbortedTransactionNorCarriesItIntoTheNext() {
        // given
        producer.transactionalProduce("tx-1", topic("invoices", Records.of(1)));
        producer.txnOffsetCommit("tx-1", "billing", "orders");
        producer.abort("tx-1");

        // when
        producer.transactionalProduce("tx-1", topic("audit", Records.of(1)));
        producer.commit("tx-1");

        // then
        assertThat(lineage()).isEmpty();
    }

    @Test
    void doesNotCarryACommittedTransactionIntoTheNext() {
        // given
        producer.transactionalProduce("tx-1", topic("invoices", Records.of(1)));
        producer.txnOffsetCommit("tx-1", "billing", "orders");
        producer.commit("tx-1");

        // when
        producer.transactionalProduce("tx-1", topic("audit", Records.of(1)));
        producer.commit("tx-1");

        // then
        assertThat(lineage()).extracting(FlowEdge::topic, FlowEdge::to).containsExactly(tuple("orders", "invoices"));
    }

    /// A producer that restarts mid-transaction initializes its id again, and the broker aborts what was open.
    @Test
    void dropsTheOpenTransactionWhenItsIdIsInitializedAgain() {
        // given
        producer.transactionalProduce("tx-1", topic("invoices", Records.of(1)));
        producer.txnOffsetCommit("tx-1", "billing", "orders");
        producer.initProducerId("tx-1");

        // when
        producer.transactionalProduce("tx-1", topic("payments", Records.of(1)));
        producer.txnOffsetCommit("tx-1", "billing", "refunds");
        producer.commit("tx-1");

        // then
        assertThat(lineage()).extracting(FlowEdge::topic, FlowEdge::to).containsExactly(tuple("refunds", "payments"));
    }

    @Test
    void recordsLineageOnceTheRetriedCommitSucceeds() {
        // given
        producer.transactionalProduce("tx-1", topic("invoices", Records.of(1)));
        producer.txnOffsetCommit("tx-1", "billing", "orders");

        // when
        producer.endTxn("tx-1", true, Errors.NOT_COORDINATOR);

        // then
        assertThat(lineage()).isEmpty();

        // when
        producer.commit("tx-1");

        // then
        assertThat(lineage()).extracting(FlowEdge::topic, FlowEdge::to).containsExactly(tuple("orders", "invoices"));
    }

    @Test
    void ignoresOffsetsTheBrokerRefused() {
        // given
        producer.transactionalProduce("tx-1", topic("invoices", Records.of(1)));
        producer.txnOffsetCommit(Errors.UNKNOWN_MEMBER_ID, "tx-1", "billing", "orders");

        // when
        producer.commit("tx-1");

        // then
        assertThat(lineage()).isEmpty();
    }

    /// The broker's partition leaders, group coordinator and transaction coordinator are three connections, which
    /// the gateway may serve on three threads.
    @Test
    void joinsATransactionSpreadOverConnectionsAndThreads() throws Exception {
        // given
        var toLeader = flows.connection("billing", "billing", "10.0.0.1");
        var toGroupCoordinator = flows.connection("billing", "billing", "10.0.0.1");
        var toTxnCoordinator = flows.connection("billing", "billing", "10.0.0.1");

        // when
        onAnotherThread(() -> toLeader.transactionalProduce("tx-1", topic("invoices", Records.of(1))));
        onAnotherThread(() -> toGroupCoordinator.txnOffsetCommit("tx-1", "billing", "orders"));
        onAnotherThread(() -> toTxnCoordinator.commit("tx-1"));

        // then
        assertThat(lineage()).extracting(FlowEdge::topic, FlowEdge::to).containsExactly(tuple("orders", "invoices"));
    }

    @Test
    void keepsTheTransactionsOfDifferentIdsApart() {
        // given
        producer.txnOffsetCommit("tx-1", "billing", "orders");
        producer.transactionalProduce("tx-2", topic("invoices", Records.of(1)));

        // when
        producer.commit("tx-1");
        producer.commit("tx-2");

        // then
        assertThat(lineage()).isEmpty();
    }

    @Test
    void keepsTheSameTransactionalIdOfDifferentPrincipalsApart() {
        // given
        var other = flows.connection("shipping", "shipping", "10.0.0.2");
        producer.txnOffsetCommit("tx-1", "billing", "orders");
        other.transactionalProduce("tx-1", topic("parcels", Records.of(1)));

        // when
        producer.commit("tx-1");
        other.commit("tx-1");

        // then
        assertThat(lineage()).isEmpty();
    }

    @Test
    void recordsOneEdgeForTheManyTransactionalIdsOfAnApplication() {
        // when
        for (int task = 0; task < 12; task++) {
            var tasks = flows.connection("billing", "billing-" + task, "10.0.0.1");
            commitOrdersToInvoices(tasks, "billing-0_" + task);
        }

        // then
        assertThat(lineage())
                .extracting(FlowEdge::application, FlowEdge::topic, FlowEdge::to)
                .containsExactly(tuple("billing", "orders", "invoices"));
    }

    /// Without a `client.id` of its own, a transactional producer calls itself `producer-<transactional.id>`.
    @Test
    void namesProducersWithADefaultClientIdAfterTheGroupTheyCommitOffsetsFor() {
        // when
        for (int task = 0; task < 12; task++) {
            var transactionalId = "billing-tx-" + task;
            commitOrdersToInvoices(flows.connection("billing", "producer-" + transactionalId, "10.0.0.1"), transactionalId);
        }

        // then
        assertThat(flows.capture.snapshot())
                .extracting(FlowEdge::kind, FlowEdge::application, FlowEdge::topic, FlowEdge::to)
                .containsExactlyInAnyOrder(
                        tuple(FlowEdgeKind.LINEAGE, "billing", "orders", "invoices"),
                        tuple(FlowEdgeKind.WRITES, "billing", "invoices", null));
    }

    @Test
    void leavesAProducerWithADefaultClientIdAndNoOffsetsUnidentified() {
        // when
        for (int task = 0; task < 12; task++) {
            var transactionalId = "audit-tx-" + task;
            var producer = flows.connection("audit", "producer-" + transactionalId, "10.0.0.1");
            producer.transactionalProduce(transactionalId, topic("events", Records.of(1)));
            producer.commit(transactionalId);
        }

        // then
        assertThat(flows.capture.snapshot()).singleElement().satisfies(edge -> {
            assertThat(edge.kind()).isEqualTo(FlowEdgeKind.WRITES);
            assertThat(edge.unidentified()).isTrue();
        });
    }

    @Test
    void keepsTheClientIdAProducerSetOverItsGroup() {
        // when
        commitOrdersToInvoices(flows.connection("billing", "invoicer", "10.0.0.1"), "tx-1");

        // then
        assertThat(flows.capture.snapshot()).extracting(FlowEdge::application).containsOnly("invoicer");
    }

    @Test
    void recordsNoLineageFromATopicToItself() {
        // given
        producer.transactionalProduce("tx-1", topic("orders", Records.of(1)), topic("invoices", Records.of(1)));
        producer.txnOffsetCommit("tx-1", "billing", "orders");

        // when
        producer.commit("tx-1");

        // then
        assertThat(lineage()).extracting(FlowEdge::topic, FlowEdge::to).containsExactly(tuple("orders", "invoices"));
    }

    @Test
    void namesTheTopicsTheClientUsedWhenTheSourceIsVirtual() {
        // given
        producer.addPartitionsToTxn("tx-1", "invoices");
        producer.transactionalProduce("tx-1", topic("invoices", Records.of(1)));
        producer.txnOffsetCommit("tx-1", "billing", "eu.orders");

        // when
        producer.commit("tx-1");

        // then
        assertThat(lineage())
                .extracting(FlowEdge::topic, FlowEdge::physicalTopic, FlowEdge::to)
                .containsExactly(tuple("eu.orders", "orders", "invoices"));
    }

    @Test
    void namesTheTopicsTheClientUsedWhenTheTargetIsVirtual() {
        // given
        producer.addPartitionsToTxn("tx-1", "eu.orders");
        producer.transactionalProduce("tx-1", topic("eu.orders", Records.of(1)));
        producer.txnOffsetCommit("tx-1", "billing", "payments");

        // when
        producer.commit("tx-1");

        // then
        assertThat(lineage()).extracting(FlowEdge::topic, FlowEdge::to).containsExactly(tuple("payments", "eu.orders"));
    }

    @Test
    void movesLastSeenToTheLatestCommit() {
        // given
        commitOrdersToInvoices(producer, "tx-1");
        flows.millis.addAndGet(5_000);

        // when
        commitOrdersToInvoices(producer, "tx-1");

        // then
        assertThat(lineage()).extracting(FlowEdge::lastSeen)
                .containsExactly(Instant.ofEpochMilli(flows.millis.get()));
    }

    @Test
    void forgetsLineageIdleForLongerThanTheRetention() {
        // given
        commitOrdersToInvoices(producer, "tx-1");

        // when
        flows.millis.addAndGet(Duration.ofDays(31).toMillis());

        // then
        assertThat(flows.capture.snapshot()).isEmpty();
    }

    @Test
    void keepsATransactionThatWasIdleForFiveMinutes() {
        // given
        producer.transactionalProduce("tx-1", topic("invoices", Records.of(1)));
        producer.txnOffsetCommit("tx-1", "billing", "orders");
        flows.millis.addAndGet(Duration.ofMinutes(5).toMillis());
        flows.capture.snapshot();

        // when
        producer.commit("tx-1");

        // then
        assertThat(lineage()).hasSize(1);
    }

    @Test
    void forgetsATransactionIdleForADay() {
        // given
        producer.transactionalProduce("tx-1", topic("invoices", Records.of(1)));
        producer.txnOffsetCommit("tx-1", "billing", "orders");
        flows.millis.addAndGet(Duration.ofDays(1).toMillis());
        flows.capture.snapshot();

        // when
        producer.commit("tx-1");

        // then
        assertThat(lineage()).isEmpty();
    }

    @Test
    void doesNotFollowANewTransactionBeyondTheCap() {
        // given
        openTransactions(CAP);
        producer.transactionalProduce("one-too-many", topic("invoices", Records.of(1)));
        producer.txnOffsetCommit("one-too-many", "billing", "payments");

        // when
        producer.commit("one-too-many");
        producer.txnOffsetCommit("tx-0", "billing", "orders");
        producer.commit("tx-0");

        // then
        assertThat(lineage()).extracting(FlowEdge::topic).containsExactly("orders");
    }

    @Test
    void makesRoomForNewTransactionsByForgettingIdleOnes() {
        // given
        openTransactions(CAP);
        flows.millis.addAndGet(Duration.ofDays(1).toMillis());
        flows.capture.snapshot();

        // when
        commitOrdersToInvoices(producer, "new-after-idle");

        // then
        assertThat(lineage()).hasSize(1);
    }

    private void openTransactions(int count) {
        var records = Records.of(1);
        for (int i = 0; i < count; i++) {
            producer.transactionalProduce("tx-" + i, topic("invoices", records));
        }
    }

    private static void commitOrdersToInvoices(FlowHarness.Connection connection, String transactionalId) {
        connection.transactionalProduce(transactionalId, topic("invoices", Records.of(1)));
        connection.txnOffsetCommit(transactionalId, "billing", "orders");
        connection.commit(transactionalId);
    }

    private static void onAnotherThread(Runnable step) throws InterruptedException {
        var thread = new Thread(step);
        thread.start();
        thread.join();
    }

    private List<FlowEdge> lineage() {
        return flows.capture.snapshot().stream().filter(edge -> edge.kind() == FlowEdgeKind.LINEAGE).toList();
    }
}
