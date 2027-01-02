package io.jonasg.kawa.it;

import io.jonasg.kawa.config.HeaderEqualsFilterConfig;
import io.jonasg.kawa.config.VirtualTopicConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.requests.FetchMetadata;
import org.apache.kafka.common.requests.FetchRequest;
import org.apache.kafka.common.requests.FetchResponse;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.clients.CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG;
import static org.assertj.core.api.Assertions.assertThat;

/// What a client receives from a fetch session it dropped one partition of a virtual topic from.
class VirtualTopicFetchSessionPartitionsIT extends GatewayTestSupport {

    private static final short FETCH_VERSION = 11;

    @Override
    protected Map<String, VirtualTopicConfig> filteredVirtualTopics() {
        return Map.of("accounts", new VirtualTopicConfig("accounts-v2",
                new HeaderEqualsFilterConfig("tenant", "acme")));
    }

    @Override
    protected List<NewTopic> initialTopics() {
        return List.of(new NewTopic("accounts-v2", 3, (short) 1));
    }

    @Override
    protected String groupId() {
        return "virtual-topic-fetch-session-it";
    }

    @Test
    void keepsFilteringThePartitionsLeftInTheSession() throws Exception {
        try (var raw = RawKafkaConnection.authenticated(gatewayBootstrap)) {
            // given: a session over all partitions, still empty
            Map<TopicPartition, FetchRequest.PartitionData> all = new LinkedHashMap<>();
            for (int partition = 0; partition < 3; partition++) {
                all.put(new TopicPartition("accounts", partition), from(0));
            }
            var created = (FetchResponse) raw.send(FetchRequest.Builder.forConsumer(FETCH_VERSION, 100, 1, all)
                    .metadata(FetchMetadata.INITIAL)
                    .build());
            assertThat(created.sessionId()).isNotZero();
            produceToPartitionOne("acme", "globex");

            // when: partition 0 is dropped from the session
            var incremental = (FetchResponse) raw.send(FetchRequest.Builder.forConsumer(FETCH_VERSION, 5000, 1, Map.of())
                    .metadata(new FetchMetadata(created.sessionId(), 1))
                    .removed(List.of(new TopicIdPartition(Uuid.ZERO_UUID, 0, "accounts")))
                    .build());

            // then
            assertThat(incremental.data().responses()).singleElement().satisfies(topic -> {
                assertThat(topic.topic()).isEqualTo("accounts");
                assertThat(topic.partitions()).singleElement().satisfies(partition -> {
                    assertThat(partition.partitionIndex()).isEqualTo(1);
                    assertThat(values(partition)).containsExactly("acme");
                });
            });
        }
    }

    private static FetchRequest.PartitionData from(long offset) {
        return new FetchRequest.PartitionData(Uuid.ZERO_UUID, offset, 0L, 1024 * 1024, Optional.empty());
    }

    /// One batch, so that a single fetch holds every record. The value repeats the `tenant` header.
    private static void produceToPartitionOne(String... tenants) throws Exception {
        var props = new Properties();
        props.put(BOOTSTRAP_SERVERS_CONFIG, brokerBootstrap);
        props.put(KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put("linger.ms", "1000");
        try (var producer = new KafkaProducer<String, String>(props)) {
            var sent = new ArrayList<java.util.concurrent.Future<?>>();
            for (String tenant : tenants) {
                var record = new ProducerRecord<>("accounts-v2", 1, "key", tenant);
                record.headers().add("tenant", tenant.getBytes(StandardCharsets.UTF_8));
                sent.add(producer.send(record));
            }
            producer.flush();
            for (var future : sent) {
                future.get(10, TimeUnit.SECONDS);
            }
        }
    }

    private static List<String> values(FetchResponseData.PartitionData partition) {
        List<String> values = new ArrayList<>();
        for (Record record : ((MemoryRecords) partition.records()).records()) {
            values.add(StandardCharsets.UTF_8.decode(record.value()).toString());
        }
        return values;
    }
}
