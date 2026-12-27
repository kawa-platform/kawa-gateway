package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.config.ModuleConfig;
import io.jonasg.kawa.config.ModuleId;
import io.jonasg.kawa.config.VirtualTopicConfig;
import io.jonasg.kawa.core.GatewayContext;
import io.jonasg.kawa.core.InterceptorPipeline;
import io.jonasg.kawa.protocol.kafka.KafkaClientRequest;
import io.jonasg.kawa.protocol.kafka.KafkaHeader;
import io.jonasg.kawa.protocol.kafka.KafkaResponse;
import io.jonasg.kawa.virtualtopic.FetchSessionRegistry;
import io.jonasg.kawa.virtualtopic.VirtualTopicInterceptor;
import io.jonasg.kawa.virtualtopic.VirtualTopicManager;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor;
import org.apache.kafka.clients.consumer.internals.ConsumerProtocol;
import org.apache.kafka.common.message.AddPartitionsToTxnRequestData;
import org.apache.kafka.common.message.AddPartitionsToTxnResponseData;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatRequestData;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatResponseData;
import org.apache.kafka.common.message.EndTxnRequestData;
import org.apache.kafka.common.message.EndTxnResponseData;
import org.apache.kafka.common.message.FetchRequestData;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.message.HeartbeatRequestData;
import org.apache.kafka.common.message.HeartbeatResponseData;
import org.apache.kafka.common.message.InitProducerIdRequestData;
import org.apache.kafka.common.message.InitProducerIdResponseData;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.JoinGroupResponseData;
import org.apache.kafka.common.message.OffsetCommitRequestData;
import org.apache.kafka.common.message.OffsetCommitResponseData;
import org.apache.kafka.common.message.OffsetFetchRequestData;
import org.apache.kafka.common.message.OffsetFetchResponseData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.message.SyncGroupRequestData;
import org.apache.kafka.common.message.SyncGroupResponseData;
import org.apache.kafka.common.message.TxnOffsetCommitRequestData;
import org.apache.kafka.common.message.TxnOffsetCommitResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.utils.Utils;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/// The flow interceptor in front of the real virtual topic interceptor, as the gateway orders them, with
/// virtual topic `eu.orders` on physical `orders`. Requests and responses go through both hooks the way the
/// gateway sends them, so responses carry the physical names the broker answers with.
final class FlowHarness {

    private static final short PRODUCE = 0;
    private static final short FETCH = 1;
    private static final short OFFSET_COMMIT = 8;
    private static final short OFFSET_FETCH = 9;
    private static final short JOIN_GROUP = 11;
    private static final short SYNC_GROUP = 14;
    private static final short INIT_PRODUCER_ID = 22;
    private static final short ADD_PARTITIONS_TO_TXN = 24;
    private static final short END_TXN = 26;
    private static final short TXN_OFFSET_COMMIT = 28;

    final AtomicLong millis = new AtomicLong(Instant.parse("2026-12-24T10:00:00Z").toEpochMilli());
    final AtomicBoolean brokenClock = new AtomicBoolean();
    final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    final FlowCapture capture;
    final InterceptorPipeline pipeline;

    FlowHarness() {
        var virtualTopics = new VirtualTopicManager(Map.of("eu.orders", new VirtualTopicConfig("orders")));
        var fetchSessions = new FetchSessionRegistry();
        CoarseClock clock = () -> {
            if (brokenClock.get()) {
                throw new IllegalStateException("broken clock");
            }
            return millis.get();
        };
        capture = new FlowCapture(clock, registry);
        pipeline = InterceptorPipeline.builder()
                .module(ModuleId.DATA_FLOWS, new FlowInterceptor(capture, virtualTopics, fetchSessions))
                .always(new VirtualTopicInterceptor(virtualTopics, fetchSessions))
                .build();
        dataFlows(true);
    }

    void dataFlows(boolean enabled) {
        pipeline.reload(Map.of(ModuleId.DATA_FLOWS.id(), new ModuleConfig(ModuleId.DATA_FLOWS, enabled)));
    }

    double captureErrors() {
        return registry.find("kawa.flows.capture.errors").meters().stream()
                .map(Meter::measure)
                .mapToDouble(measurements -> measurements.iterator().next().getValue())
                .sum();
    }

    /// One client connection. Each one is its own request source.
    Connection connection(String principal, String clientId, String host) {
        return new Connection(principal, clientId, host);
    }

    static Topic topic(String name, MemoryRecords... partitions) {
        return new Topic(name, Arrays.asList(partitions), (short) 0);
    }

    static Topic failedTopic(String name, short errorCode, MemoryRecords records) {
        return new Topic(name, List.of(records), errorCode);
    }

    record Topic(String name, List<MemoryRecords> partitions, short errorCode) {
    }

    final class Connection {

        private final String principal;
        private final String clientId;
        private final String host;

        private Connection(String principal, String clientId, String host) {
            this.principal = principal;
            this.clientId = clientId;
            this.host = host;
        }

        private GatewayContext context() {
            var context = new GatewayContext(this, 0L, principal);
            context.clientHost(host);
            return context;
        }

        /// A Produce request and the broker's successful answer. Returns the request as forwarded.
        ProduceRequestData produce(Topic... topics) {
            return produce(new ProduceRequestData(), topics);
        }

        /// A Produce request within the transaction of `transactionalId`, answered successfully.
        ProduceRequestData transactionalProduce(String transactionalId, Topic... topics) {
            return produce(new ProduceRequestData().setTransactionalId(transactionalId), topics);
        }

        private ProduceRequestData produce(ProduceRequestData data, Topic... topics) {
            for (Topic topic : topics) {
                var partitions = new ArrayList<ProduceRequestData.PartitionProduceData>();
                for (int i = 0; i < topic.partitions().size(); i++) {
                    partitions.add(new ProduceRequestData.PartitionProduceData().setIndex(i).setRecords(topic.partitions().get(i)));
                }
                data.topicData().add(new ProduceRequestData.TopicProduceData().setName(topic.name()).setPartitionData(partitions));
            }
            var context = context();
            pipeline.onRequest(context, KafkaClientRequest.of(KafkaHeader.of(PRODUCE, (short) 9, 1, clientId), data));
            var response = new ProduceResponseData();
            data.topicData().forEach(topic -> response.responses().add(new ProduceResponseData.TopicProduceResponse()
                    .setName(topic.name())
                    .setPartitionResponses(topic.partitionData().stream()
                            .map(partition -> new ProduceResponseData.PartitionProduceResponse().setIndex(partition.index()))
                            .toList())));
            pipeline.onResponse(context, KafkaResponse.of(KafkaHeader.of(PRODUCE, (short) 9, 1, clientId), response));
            return data;
        }

        /// An OffsetCommit for `topics`, answered successfully.
        void offsetCommit(String group, String... topics) {
            offsetCommit(Errors.NONE, group, topics);
        }

        /// An OffsetCommit for `topics`, answered with `error` for every partition.
        void offsetCommit(Errors error, String group, String... topics) {
            var data = new OffsetCommitRequestData().setGroupId(group);
            for (String name : topics) {
                data.topics().add(new OffsetCommitRequestData.OffsetCommitRequestTopic()
                        .setName(name)
                        .setPartitions(List.of(new OffsetCommitRequestData.OffsetCommitRequestPartition())));
            }
            send(OFFSET_COMMIT, (short) 7, data, () -> {
                var response = new OffsetCommitResponseData();
                data.topics().forEach(topic -> response.topics().add(new OffsetCommitResponseData.OffsetCommitResponseTopic()
                        .setName(topic.name())
                        .setPartitions(List.of(new OffsetCommitResponseData.OffsetCommitResponsePartition().setErrorCode(error.code())))));
                return response;
            });
        }

        /// The InitProducerId a transactional producer starts with, answered successfully.
        void initProducerId(String transactionalId) {
            var data = new InitProducerIdRequestData().setTransactionalId(transactionalId);
            send(INIT_PRODUCER_ID, (short) 4, data, InitProducerIdResponseData::new);
        }

        /// What a client on the older transaction protocol sends the coordinator before it produces to `topics`.
        void addPartitionsToTxn(String transactionalId, String... topics) {
            var data = new AddPartitionsToTxnRequestData().setV3AndBelowTransactionalId(transactionalId);
            for (String name : topics) {
                data.v3AndBelowTopics().add(new AddPartitionsToTxnRequestData.AddPartitionsToTxnTopic()
                        .setName(name)
                        .setPartitions(List.of(0)));
            }
            send(ADD_PARTITIONS_TO_TXN, (short) 3, data, AddPartitionsToTxnResponseData::new);
        }

        /// A TxnOffsetCommit for `topics`, answered successfully.
        void txnOffsetCommit(String transactionalId, String group, String... topics) {
            txnOffsetCommit(Errors.NONE, transactionalId, group, topics);
        }

        /// A TxnOffsetCommit for `topics`, answered with `error` for every partition.
        void txnOffsetCommit(Errors error, String transactionalId, String group, String... topics) {
            var data = new TxnOffsetCommitRequestData().setTransactionalId(transactionalId).setGroupId(group);
            for (String name : topics) {
                data.topics().add(new TxnOffsetCommitRequestData.TxnOffsetCommitRequestTopic()
                        .setName(name)
                        .setPartitions(List.of(new TxnOffsetCommitRequestData.TxnOffsetCommitRequestPartition())));
            }
            send(TXN_OFFSET_COMMIT, (short) 4, data, () -> {
                var response = new TxnOffsetCommitResponseData();
                data.topics().forEach(topic -> response.topics().add(new TxnOffsetCommitResponseData.TxnOffsetCommitResponseTopic()
                        .setName(topic.name())
                        .setPartitions(List.of(new TxnOffsetCommitResponseData.TxnOffsetCommitResponsePartition()
                                .setErrorCode(error.code())))));
                return response;
            });
        }

        /// An EndTxn that commits, answered successfully.
        void commit(String transactionalId) {
            endTxn(transactionalId, true, Errors.NONE);
        }

        /// An EndTxn that aborts, answered successfully.
        void abort(String transactionalId) {
            endTxn(transactionalId, false, Errors.NONE);
        }

        void endTxn(String transactionalId, boolean committed, Errors error) {
            var data = new EndTxnRequestData().setTransactionalId(transactionalId).setCommitted(committed);
            send(END_TXN, (short) 4, data, () -> new EndTxnResponseData().setErrorCode(error.code()));
        }

        /// An OffsetFetch for `topics`, answered successfully.
        void offsetFetch(String group, String... topics) {
            var data = new OffsetFetchRequestData().setGroupId(group).setTopics(Arrays.stream(topics)
                    .map(name -> new OffsetFetchRequestData.OffsetFetchRequestTopic().setName(name).setPartitionIndexes(List.of(0)))
                    .toList());
            send(OFFSET_FETCH, (short) 5, data, () -> new OffsetFetchResponseData().setTopics(data.topics().stream()
                    .map(topic -> new OffsetFetchResponseData.OffsetFetchResponseTopic().setName(topic.name()))
                    .toList()));
        }

        /// A classic consumer's JoinGroup, subscribing to `topics`, answered successfully.
        void joinGroup(String group, String... topics) {
            joinGroup(Errors.NONE, group, topics);
        }

        /// A classic consumer's JoinGroup, subscribing to `topics`, answered with `error`.
        void joinGroup(Errors error, String group, String... topics) {
            var subscription = ConsumerProtocol.serializeSubscription(new ConsumerPartitionAssignor.Subscription(List.of(topics)));
            var data = new JoinGroupRequestData().setGroupId(group).setProtocolType("consumer");
            data.protocols().add(new JoinGroupRequestData.JoinGroupRequestProtocol()
                    .setName("range")
                    .setMetadata(Utils.toArray(subscription)));
            send(JOIN_GROUP, (short) 9, data, () -> new JoinGroupResponseData().setErrorCode(error.code()));
        }

        /// A classic consumer's SyncGroup, which names no topics, answered successfully.
        void syncGroup(String group) {
            var data = new SyncGroupRequestData().setGroupId(group).setProtocolType("consumer");
            send(SYNC_GROUP, (short) 5, data, SyncGroupResponseData::new);
        }

        /// A classic consumer's Heartbeat, answered successfully.
        void classicHeartbeat(String group) {
            classicHeartbeat(Errors.NONE, group);
        }

        /// A classic consumer's Heartbeat, answered with `error`.
        void classicHeartbeat(Errors error, String group) {
            var data = new HeartbeatRequestData().setGroupId(group).setGenerationId(1).setMemberId("member-1");
            send(ApiKeys.HEARTBEAT.id, (short) 4, data, () -> new HeartbeatResponseData().setErrorCode(error.code()));
        }

        /// A KIP-848 heartbeat. `topics` is `null` when the subscription did not change since the last one.
        void heartbeat(String group, @Nullable List<String> topics) {
            var data = new ConsumerGroupHeartbeatRequestData().setGroupId(group).setSubscribedTopicNames(topics);
            send(ApiKeys.CONSUMER_GROUP_HEARTBEAT.id, ApiKeys.CONSUMER_GROUP_HEARTBEAT.latestVersion(), data,
                    ConsumerGroupHeartbeatResponseData::new);
        }

        /// A KIP-848 heartbeat subscribing by regular expression, without topic names.
        void heartbeatByRegex(String group, String regex) {
            var data = new ConsumerGroupHeartbeatRequestData().setGroupId(group).setSubscribedTopicRegex(regex);
            send(ApiKeys.CONSUMER_GROUP_HEARTBEAT.id, ApiKeys.CONSUMER_GROUP_HEARTBEAT.latestVersion(), data,
                    ConsumerGroupHeartbeatResponseData::new);
        }

        private void send(short apiKey, short version, ApiMessage request, Supplier<ApiMessage> answer) {
            var context = context();
            var header = KafkaHeader.of(apiKey, version, 1, clientId);
            pipeline.onRequest(context, KafkaClientRequest.of(header, request));
            pipeline.onResponse(context, KafkaResponse.of(header, answer.get()));
        }

        /// A Fetch outside a session (session id 0, final epoch) naming `requested`, answered with `answered`
        /// under the broker's (physical) names.
        void fetch(List<String> requested, Topic... answered) {
            fetch(0, -1, 0, requested, answered);
        }

        /// A Fetch in a session. `requested` is empty for an incremental fetch that leaves its topics out.
        void fetch(int sessionId, int sessionEpoch, int answeredSessionId, List<String> requested, Topic... answered) {
            var data = new FetchRequestData().setSessionId(sessionId).setSessionEpoch(sessionEpoch);
            requested.forEach(name -> data.topics().add(new FetchRequestData.FetchTopic()
                    .setTopic(name)
                    .setPartitions(List.of(new FetchRequestData.FetchPartition().setPartition(0)))));
            var context = context();
            pipeline.onRequest(context, KafkaClientRequest.of(KafkaHeader.of(FETCH, (short) 11, 1, clientId), data));
            var response = new FetchResponseData().setSessionId(answeredSessionId);
            for (Topic topic : answered) {
                var partitions = new ArrayList<FetchResponseData.PartitionData>();
                for (int i = 0; i < topic.partitions().size(); i++) {
                    partitions.add(new FetchResponseData.PartitionData()
                            .setPartitionIndex(i)
                            .setErrorCode(topic.errorCode())
                            .setRecords(topic.partitions().get(i)));
                }
                response.responses().add(new FetchResponseData.FetchableTopicResponse()
                        .setTopic(topic.name())
                        .setPartitions(partitions));
            }
            pipeline.onResponse(context, KafkaResponse.of(KafkaHeader.of(FETCH, (short) 11, 1, clientId), response));
        }
    }
}
