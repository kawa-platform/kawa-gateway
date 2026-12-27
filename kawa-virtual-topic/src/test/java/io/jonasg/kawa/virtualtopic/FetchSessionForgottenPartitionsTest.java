package io.jonasg.kawa.virtualtopic;

import io.jonasg.kawa.config.HeaderEqualsFilterConfig;
import io.jonasg.kawa.config.VirtualTopicConfig;
import io.jonasg.kawa.core.GatewayContext;
import io.jonasg.kawa.virtualtopic.transform.FetchVirtualTopicTransform;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.message.FetchRequestData;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.record.internal.SimpleRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/// A fetch session that forgets some of a topic's partitions keeps serving the others as the virtual topic.
class FetchSessionForgottenPartitionsTest {

    private static final int SESSION = 42;

    private final Object client = new Object();
    private final FetchSessionRegistry sessions = new FetchSessionRegistry();
    private final FetchVirtualTopicTransform transform = new FetchVirtualTopicTransform(
            new VirtualTopicManager(Map.of("orders",
                    new VirtualTopicConfig("orders.raw", new HeaderEqualsFilterConfig("tenant", "acme")))),
            sessions);

    @BeforeEach
    void establishASessionOverAllPartitions() {
        var response = exchange(request(0, 0, 0, 1, 2), response(0, 1, 2));
        assertDelivers(response, 0, 1, 2);
    }

    @Test
    void keepsServingTheOtherPartitionsAfterOneIsForgotten() {
        // when
        var request = request(SESSION, 1);
        request.forgottenTopicsData().add(forgotten(0));
        var response = exchange(request, response(1));

        // then
        assertDelivers(response, 1);
    }

    @Test
    void keepsServingTheOtherPartitionsOnLaterIdleFetches() {
        // given
        var request = request(SESSION, 1);
        request.forgottenTopicsData().add(forgotten(0));
        exchange(request, response());

        // when
        var response = exchange(request(SESSION, 2), response(1, 2));

        // then
        assertDelivers(response, 1, 2);
    }

    @Test
    void servesAPartitionNamedByTheRequestThatForgetsAnother() {
        // when
        var request = request(SESSION, 1, 1);
        request.forgottenTopicsData().add(forgotten(0));
        var response = exchange(request, response(1));

        // then
        assertDelivers(response, 1);
    }

    @Test
    void keepsServingEveryPartitionWhenAForgottenTopicNamesNoPartition() {
        // when
        var request = request(SESSION, 1);
        request.forgottenTopicsData().add(forgotten());
        var response = exchange(request, response(0, 1, 2));

        // then
        assertDelivers(response, 0, 1, 2);
    }

    @Test
    void keepsServingTheLastPartitionAfterTheOthersAreForgottenOneByOne() {
        // given
        var first = request(SESSION, 1);
        first.forgottenTopicsData().add(forgotten(0));
        exchange(first, response());
        var second = request(SESSION, 2);
        second.forgottenTopicsData().add(forgotten(1));
        exchange(second, response());

        // when
        var response = exchange(request(SESSION, 3), response(2));

        // then
        assertDelivers(response, 2);
    }

    @Test
    void asksForAFullFetchWhenTheSessionIsUnknown() {
        // when: an incremental fetch of a session the gateway never saw
        var response = exchange(request(99, 5), response(0, 1).setSessionId(99));

        // then
        assertAsksForAFullFetch(response);
    }

    @Test
    void asksForAFullFetchOnceTheSessionWasDropped() {
        // given
        sessions.removeSession(client, SESSION);

        // when
        var response = exchange(request(SESSION, 1), response(1));

        // then
        assertAsksForAFullFetch(response);
    }

    @Test
    void passesOnNothingWhenOneTopicOfTheResponseWasNeverNamed() {
        // given
        var created = request(0, 0);
        created.topics().add(payments());
        exchange(created, withPayments(response().setSessionId(7)));

        // when
        var response = exchange(request(7, 1), withPayments(response(1).setSessionId(7)));

        // then
        assertAsksForAFullFetch(response);
    }

    /// A consumer recovering from a session error or a reconnect asks for a new session with a full fetch that
    /// still carries the old session id, at epoch 0.
    @Test
    void servesTheNewSessionOfAFullFetchThatClosesAnOldOne() {
        // when
        var created = exchange(request(SESSION, 0, 0, 1, 2), response(0, 1, 2).setSessionId(43));
        var next = exchange(request(43, 1), response(1).setSessionId(43));

        // then
        assertDelivers(created, 0, 1, 2);
        assertDelivers(next, 1);
    }

    @Test
    void servesAFullFetchThatClosesAnUnknownSession() {
        // when
        var created = exchange(request(99, 0, 0, 1), response(0, 1).setSessionId(43));
        var next = exchange(request(43, 1), response(1).setSessionId(43));

        // then
        assertDelivers(created, 0, 1);
        assertDelivers(next, 1);
    }

    @Test
    void servesAFullFetchThatClosesASessionAndGetsNoNewOne() {
        // when
        var response = exchange(request(99, 0, 0, 1), response(0, 1).setSessionId(0));

        // then
        assertDelivers(response, 0, 1);
    }

    @Test
    void keepsServingASessionOfAPlainTopic() {
        // given
        var created = request(0, 0);
        created.topics().add(payments());
        exchange(created, withPayments(response().setSessionId(7)));

        // when
        var response = exchange(request(7, 1), withPayments(response().setSessionId(7)));

        // then
        assertThat(response.errorCode()).isEqualTo(Errors.NONE.code());
        assertThat(response.responses()).singleElement().satisfies(FetchSessionForgottenPartitionsTest::assertUntouched);
    }

    @Test
    void keepsServingASessionThatNamesThePhysicalTopicItself() {
        // given: the physical topic of a virtual topic, fetched by its own name
        var created = request(0, 0, 0);
        created.topics().getFirst().setTopic("orders.raw");
        exchange(created, response(0).setSessionId(7));

        // when
        var response = exchange(request(7, 1), response(0).setSessionId(7));

        // then
        assertThat(response.errorCode()).isEqualTo(Errors.NONE.code());
        assertThat(response.responses()).singleElement().satisfies(topic -> {
            assertThat(topic.topic()).isEqualTo("orders.raw");
            assertThat(values(topic.partitions().getFirst())).containsExactly("acme", "globex");
        });
    }

    @Test
    void servesBothTopicsOfASessionAfterAPartitionOfTheVirtualOneIsForgotten() {
        // given
        var created = request(0, 0, 0, 1, 2);
        created.topics().add(payments());
        exchange(created, withPayments(response(0, 1, 2).setSessionId(7)));
        var forgetting = request(7, 1);
        forgetting.forgottenTopicsData().add(forgotten(0));
        exchange(forgetting, response().setSessionId(7));

        // when
        var response = exchange(request(7, 2), withPayments(response(1, 2).setSessionId(7)));

        // then
        assertThat(response.errorCode()).isEqualTo(Errors.NONE.code());
        assertThat(response.responses()).extracting(FetchResponseData.FetchableTopicResponse::topic)
                .containsExactly("orders", "payments");
        assertUntouched(response.responses().get(1));
        response.responses().remove(1);
        assertDelivers(response, 1, 2);
    }

    private static FetchRequestData.FetchTopic payments() {
        return new FetchRequestData.FetchTopic().setTopic("payments")
                .setPartitions(List.of(new FetchRequestData.FetchPartition().setPartition(0)));
    }

    /// Adds the plain topic's records to the broker's answer.
    private static FetchResponseData withPayments(FetchResponseData response) {
        response.responses().add(new FetchResponseData.FetchableTopicResponse()
                .setTopic("payments")
                .setPartitions(List.of(new FetchResponseData.PartitionData()
                        .setPartitionIndex(0)
                        .setRecords(MemoryRecords.withRecords(Compression.NONE, record("acme"), record("globex"))))));
        return response;
    }

    private static void assertUntouched(FetchResponseData.FetchableTopicResponse topic) {
        assertThat(topic.topic()).isEqualTo("payments");
        assertThat(values(topic.partitions().getFirst())).containsExactly("acme", "globex");
    }

    private static void assertAsksForAFullFetch(FetchResponseData response) {
        assertThat(response.errorCode()).isEqualTo(Errors.FETCH_SESSION_ID_NOT_FOUND.code());
        assertThat(response.responses()).isEmpty();
    }

    private static List<String> values(FetchResponseData.PartitionData partition) {
        List<String> values = new ArrayList<>();
        for (Record record : ((MemoryRecords) partition.records()).records()) {
            values.add(StandardCharsets.UTF_8.decode(record.value()).toString());
        }
        return values;
    }

    private FetchResponseData exchange(FetchRequestData request, FetchResponseData response) {
        var context = new GatewayContext(client, System.nanoTime());
        transform.onRequest(context, request);
        transform.onResponse(context, response);
        return response;
    }

    private static FetchRequestData request(int sessionId, int epoch, int... partitions) {
        var request = new FetchRequestData().setSessionId(sessionId).setSessionEpoch(epoch);
        if (partitions.length > 0) {
            request.topics().add(new FetchRequestData.FetchTopic().setTopic("orders")
                    .setPartitions(IntStream.of(partitions)
                            .mapToObj(partition -> new FetchRequestData.FetchPartition().setPartition(partition))
                            .toList()));
        }
        return request;
    }

    private static FetchRequestData.ForgottenTopic forgotten(Integer... partitions) {
        return new FetchRequestData.ForgottenTopic().setTopic("orders").setPartitions(List.of(partitions));
    }

    /// The broker's answer: each partition holds one record the filter keeps and one it rejects.
    private static FetchResponseData response(int... partitions) {
        var response = new FetchResponseData().setSessionId(SESSION);
        if (partitions.length > 0) {
            response.responses().add(new FetchResponseData.FetchableTopicResponse()
                    .setTopic("orders.raw")
                    .setPartitions(IntStream.of(partitions)
                            .mapToObj(partition -> new FetchResponseData.PartitionData()
                                    .setPartitionIndex(partition)
                                    .setHighWatermark(2)
                                    .setRecords(MemoryRecords.withRecords(Compression.NONE,
                                            record("acme"), record("globex"))))
                            .toList()));
        }
        return response;
    }

    private static SimpleRecord record(String tenant) {
        return new SimpleRecord(1000L, null, tenant.getBytes(StandardCharsets.UTF_8),
                new Header[]{new RecordHeader("tenant", tenant.getBytes(StandardCharsets.UTF_8))});
    }

    private static void assertDelivers(FetchResponseData response, Integer... partitions) {
        assertThat(response.responses()).singleElement().satisfies(topic -> {
            assertThat(topic.topic()).isEqualTo("orders");
            assertThat(topic.partitions()).extracting(FetchResponseData.PartitionData::partitionIndex)
                    .containsExactly(partitions);
            assertThat(topic.partitions())
                    .allSatisfy(partition -> assertThat(values(partition)).containsExactly("acme"));
        });
    }
}
