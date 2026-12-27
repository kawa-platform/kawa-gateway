package io.jonasg.kawa.server;

import io.jonasg.kawa.config.DynamicConfig;
import io.jonasg.kawa.config.ModuleConfig;
import io.jonasg.kawa.config.ModuleId;
import io.jonasg.kawa.dataflows.FlowCapture;
import io.jonasg.kawa.dataflows.FlowFlusher;
import io.jonasg.kawa.dataflows.FlowRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/// Writes what this instance has seen to the flows topic every 30 s while the data flows module
/// ([ModuleId#DATA_FLOWS]) is on, directly to the broker. Everything that talks to the broker runs on a thread of
/// its own, and a failure only drops the records of that flush.
final class FlowsTopicFlusher implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(FlowsTopicFlusher.class);

    private static final long FLUSH_SECONDS = 30;
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);

    private final String flowsTopic;
    private final FlowCapture capture;
    private final FlowFlusher flusher;
    private final Properties producerProperties = new Properties();
    /// `null` while not flushing. Guarded by `this`.
    private @Nullable Session session;

    FlowsTopicFlusher(String bootstrapServers, String flowsTopic, Properties brokerSecurity, FlowCapture capture,
            FlowFlusher flusher) {
        this.flowsTopic = flowsTopic;
        this.capture = capture;
        this.flusher = flusher;
        producerProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        producerProperties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        producerProperties.put(ProducerConfig.ACKS_CONFIG, "all");
        producerProperties.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "gzip");
        producerProperties.put(ProducerConfig.LINGER_MS_CONFIG, 100);
        // a flush gives up before the next one is due
        producerProperties.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5_000);
        producerProperties.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000);
        producerProperties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 25_000);
        producerProperties.putAll(brokerSecurity);
    }

    synchronized void apply(DynamicConfig config) {
        if (!ModuleConfig.stateOf(ModuleId.DATA_FLOWS, config.modules()).enabled()) {
            if (session != null) {
                session.stop();
                session = null;
            }
        } else if (session == null) {
            session = new Session();
        }
    }

    /// Stops flushing and waits for the producer to close.
    @Override
    public synchronized void close() {
        if (session == null) {
            return;
        }
        var closing = session;
        session = null;
        closing.stop();
        try {
            if (!closing.executor.awaitTermination(3 * CLOSE_TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
                closing.executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /// One period of the module being on. Its producer is only touched by its thread.
    private final class Session {

        private final ScheduledExecutorService executor =
                Executors.newSingleThreadScheduledExecutor(Thread.ofVirtual().name("flows-topic-flusher").factory());
        private @Nullable KafkaProducer<String, String> producer;
        /// Set when a send failed: some errors leave an idempotent producer unusable, so the next flush takes a new one.
        private volatile boolean broken;
        private boolean warned;

        private Session() {
            executor.scheduleWithFixedDelay(this::flush, FLUSH_SECONDS, FLUSH_SECONDS, TimeUnit.SECONDS);
        }

        /// Ends the periodic flushes and closes the producer, after what was submitted before. Does not wait.
        private void stop() {
            executor.execute(this::closeProducer);
            executor.shutdown();
        }

        private void flush() {
            try {
                send(flusher.flush(capture.snapshot()));
            } catch (RuntimeException e) {
                failed(e);
            }
        }

        private void send(List<FlowRecord> records) {
            if (records.isEmpty()) {
                return;
            }
            if (broken) {
                closeProducer();
                broken = false;
            }
            try {
                if (producer == null) {
                    producer = new KafkaProducer<>(producerProperties, new StringSerializer(), new StringSerializer());
                }
                // fails once for the whole flush when the broker cannot be reached, instead of once per record
                producer.partitionsFor(flowsTopic);
                for (FlowRecord record : records) {
                    producer.send(new ProducerRecord<>(flowsTopic, record.key(), record.value()), (_, e) -> {
                        if (e != null) {
                            failed(e);
                        }
                    });
                }
            } catch (Exception e) {
                failed(e);
            }
        }

        private void failed(Exception e) {
            broken = true;
            flusher.failed(e);
            if (!warned) {
                log.warn("could not write to flows topic '{}': {}", flowsTopic, e.getMessage());
                warned = true;
            }
        }

        private void closeProducer() {
            if (producer != null) {
                producer.close(CLOSE_TIMEOUT);
                producer = null;
            }
        }
    }
}
