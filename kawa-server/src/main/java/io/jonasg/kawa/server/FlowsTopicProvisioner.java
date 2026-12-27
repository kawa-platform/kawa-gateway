package io.jonasg.kawa.server;

import io.jonasg.kawa.broker.BrokerAdmin;
import io.jonasg.kawa.config.DynamicConfig;
import io.jonasg.kawa.config.ModuleConfig;
import io.jonasg.kawa.config.ModuleId;
import io.jonasg.kawa.governance.TopicDescriber.TopicState;
import io.jonasg.kawa.governance.TopicSpec;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/// Makes sure the flows topic exists while the data flows module ([ModuleId#DATA_FLOWS]) is on. An existing
/// topic is used as it is. The broker is asked on a thread of its own, so applying a snapshot never waits for
/// it, and a failure is only logged: the next applied snapshot tries again.
final class FlowsTopicProvisioner {

    private static final Logger log = LoggerFactory.getLogger(FlowsTopicProvisioner.class);

    private final BrokerAdmin brokerAdmin;
    private final String flowsTopic;
    /// Set once the topic was seen or created, cleared when the module is off so switching it on checks again.
    private volatile boolean provisioned;

    FlowsTopicProvisioner(BrokerAdmin brokerAdmin, String flowsTopic) {
        this.brokerAdmin = brokerAdmin;
        this.flowsTopic = flowsTopic;
    }

    void apply(DynamicConfig config) {
        if (!ModuleConfig.stateOf(ModuleId.DATA_FLOWS, config.modules()).enabled()) {
            provisioned = false;
        } else if (!provisioned) {
            Thread.ofVirtual().name("flows-topic-provisioner").start(this::provision);
        }
    }

    private synchronized void provision() {
        if (provisioned) {
            return;
        }
        try {
            var existing = brokerAdmin.describe(List.of(flowsTopic)).toCompletableFuture().get().get(flowsTopic);
            if (existing == null) {
                brokerAdmin.createTopic(new TopicSpec(flowsTopic, 1, -1, Map.of("cleanup.policy", "compact")));
                log.info("created flows topic '{}'", flowsTopic);
            } else {
                warnWhenDifferent(existing);
            }
            provisioned = true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            Throwable cause = e;
            while ((cause instanceof ExecutionException || cause instanceof CompletionException) && cause.getCause() != null) {
                cause = cause.getCause();
            }
            if (cause instanceof TopicExistsException) {
                // another replica created it
                provisioned = true;
                return;
            }
            String reason = cause instanceof TopicAuthorizationException
                    ? "the gateway's broker principal is not authorized: it needs DESCRIBE, DESCRIBE_CONFIGS and CREATE on the topic"
                    : cause.getMessage();
            log.error("could not provision flows topic '{}': {}", flowsTopic, reason, cause);
        }
    }

    private void warnWhenDifferent(TopicState topic) {
        // only the topic's own configs are reported, and Kafka's default cleanup.policy is delete
        String cleanupPolicy = topic.configs().getOrDefault("cleanup.policy", "delete");
        if (!"compact".equals(cleanupPolicy)) {
            log.warn("flows topic '{}' exists with cleanup.policy={} instead of compact", flowsTopic, cleanupPolicy);
        }
        if (topic.partitions() != 1) {
            log.warn("flows topic '{}' exists with partition count {} instead of 1", flowsTopic, topic.partitions());
        }
    }
}
