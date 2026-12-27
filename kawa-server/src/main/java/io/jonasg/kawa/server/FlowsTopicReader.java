package io.jonasg.kawa.server;

import io.jonasg.kawa.config.DynamicConfig;
import io.jonasg.kawa.config.ModuleConfig;
import io.jonasg.kawa.config.ModuleId;
import io.jonasg.kawa.dataflows.FlowGraphStore;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Properties;

/// Reads the whole flows topic into the [FlowGraphStore] while the data flows module ([ModuleId#DATA_FLOWS]) is
/// on, directly from the broker and without a consumer group. Switching the module off stops reading and empties
/// the store. Everything that talks to the broker runs on a thread of its own.
final class FlowsTopicReader implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(FlowsTopicReader.class);

    private static final Duration RETRY_DELAY = Duration.ofMillis(500);

    private final String flowsTopic;
    private final FlowGraphStore store;
    private final Properties consumerProperties = new Properties();
    /// The thread that may write to the store, `null` while not reading. Guarded by `this`.
    private @Nullable Thread reader;

    FlowsTopicReader(String bootstrapServers, String flowsTopic, Properties brokerSecurity, FlowGraphStore store) {
        this.flowsTopic = flowsTopic;
        this.store = store;
        consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        consumerProperties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // creating the topic is the provisioner's job: a broker that auto-creates it would not compact it
        consumerProperties.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProperties.putAll(brokerSecurity);
    }

    synchronized void apply(DynamicConfig config) {
        if (!ModuleConfig.stateOf(ModuleId.DATA_FLOWS, config.modules()).enabled()) {
            close();
        } else if (reader == null) {
            reader = Thread.ofVirtual().name("flows-topic-reader").unstarted(this::run);
            reader.start();
        }
    }

    /// Stops reading without waiting for the reader thread, which can no longer write to the store.
    @Override
    public synchronized void close() {
        if (reader != null) {
            reader = null;
            store.clear();
        }
    }

    private synchronized boolean reading() {
        return reader == Thread.currentThread();
    }

    private void run() {
        boolean warned = false;
        while (reading()) {
            try (var consumer = new KafkaConsumer<String, String>(consumerProperties)) {
                read(consumer);
            } catch (Exception e) {
                if (warned) {
                    log.debug("could not read flows topic '{}', retrying", flowsTopic, e);
                } else {
                    log.warn("could not read flows topic '{}', retrying: {}", flowsTopic, e.getMessage());
                    warned = true;
                }
                pause();
            }
        }
    }

    private void read(KafkaConsumer<String, String> consumer) {
        var partitions = consumer.partitionsFor(flowsTopic);
        while (partitions == null || partitions.isEmpty()) {
            pause();
            if (!reading()) {
                return;
            }
            partitions = consumer.partitionsFor(flowsTopic);
        }
        var assigned = partitions.stream().map(partition -> new TopicPartition(flowsTopic, partition.partition())).toList();
        consumer.assign(assigned);
        consumer.seekToBeginning(assigned);
        var end = consumer.endOffsets(assigned);
        boolean caughtUp = false;
        while (reading()) {
            var records = consumer.poll(Duration.ofMillis(200));
            boolean reachedEnd = !caughtUp
                    && assigned.stream().allMatch(partition -> consumer.position(partition) >= end.get(partition));
            synchronized (this) {
                if (!reading()) {
                    return;
                }
                records.forEach(record -> {
                    if (record.key() != null) {
                        store.accept(record.key(), record.value());
                    }
                });
                if (reachedEnd) {
                    store.markCaughtUp();
                    caughtUp = true;
                }
            }
        }
    }

    private static void pause() {
        try {
            Thread.sleep(RETRY_DELAY);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
