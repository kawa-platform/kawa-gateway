package io.jonasg.kawa.server;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.jonasg.kawa.config.DynamicConfig;
import io.jonasg.kawa.config.ModuleConfig;
import io.jonasg.kawa.config.ModuleId;
import io.jonasg.kawa.governance.TopicDescriber.TopicState;
import io.jonasg.kawa.governance.TopicSpec;
import io.jonasg.kawa.test.FakeBrokerAdmin;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static io.jonasg.kawa.test.KawaAssertions.assertThatCode;

class FlowsTopicProvisionerTest {

    private static final String FLOWS_TOPIC = "kawa-flows";
    private static final TopicSpec EXPECTED =
            new TopicSpec(FLOWS_TOPIC, 1, -1, Map.of("cleanup.policy", "compact"));

    private final FakeBrokerAdmin brokerAdmin = new FakeBrokerAdmin();
    private final FlowsTopicProvisioner provisioner = new FlowsTopicProvisioner(brokerAdmin, FLOWS_TOPIC);
    private final Logger logger = (Logger) LoggerFactory.getLogger(FlowsTopicProvisioner.class);
    private final ListAppender<ILoggingEvent> logs = new ListAppender<>();

    @BeforeEach
    void captureLogs() {
        logs.start();
        logger.addAppender(logs);
    }

    @AfterEach
    void releaseLogs() {
        logger.detachAppender(logs);
    }

    @Test
    void createsACompactedSinglePartitionTopicWhenTheModuleIsOn() {
        // when
        provisioner.apply(dataFlows(true));

        // then
        awaitCreated();
    }

    @Test
    void createsNothingWhenNothingIsStoredForTheModule() {
        // when
        provisioner.apply(DynamicConfig.empty());

        // then
        assertThat(brokerAdmin.created)
                .withFailMessage(() -> "a topic was created while the module is off by default: " + brokerAdmin.created)
                .isEmpty();
    }

    @Test
    void createsNothingWhileTheModuleIsSwitchedOff() {
        // when
        provisioner.apply(dataFlows(false));

        // then
        assertThat(brokerAdmin.created)
                .withFailMessage(() -> "a topic was created while the module is off: " + brokerAdmin.created)
                .isEmpty();
    }

    @Test
    void createsTheTopicWhenTheModuleIsSwitchedOnLater() {
        // given
        provisioner.apply(dataFlows(false));

        // when
        provisioner.apply(dataFlows(true));

        // then
        awaitCreated();
    }

    @Test
    void createsTheTopicOnlyOnceAcrossSnapshots() {
        // given
        provisioner.apply(dataFlows(true));
        awaitCreated();
        brokerAdmin.states.put(FLOWS_TOPIC, new TopicState(1, 1, Map.of("cleanup.policy", "compact")));

        // when
        provisioner.apply(dataFlows(true));

        // then
        assertThat(brokerAdmin.created)
                .withFailMessage(() -> "the flows topic was not created exactly once: " + brokerAdmin.created)
                .containsExactly(EXPECTED);
    }

    @Test
    void usesAnExistingCompactedTopicAsItIs() {
        // given
        brokerAdmin.states.put(FLOWS_TOPIC, new TopicState(1, 3, Map.of("cleanup.policy", "compact")));

        // when
        provisioner.apply(dataFlows(true));

        // then
        assertThat(brokerAdmin.created)
                .withFailMessage(() -> "an existing topic was created again: " + brokerAdmin.created)
                .isEmpty();
        assertThat(brokerAdmin.deleted)
                .withFailMessage(() -> "the existing topic was deleted")
                .isEmpty();
    }

    @Test
    void warnsThatTheCleanupPolicyOfAnExistingTopicDiffers() {
        // given
        brokerAdmin.states.put(FLOWS_TOPIC, new TopicState(1, 1, Map.of("cleanup.policy", "delete")));

        // when
        provisioner.apply(dataFlows(true));

        // then
        awaitLog(Level.WARN, FLOWS_TOPIC, "cleanup.policy");
        assertThat(brokerAdmin.created)
                .withFailMessage(() -> "an existing topic was created again: " + brokerAdmin.created)
                .isEmpty();
    }

    @Test
    void warnsThatThePartitionCountOfAnExistingTopicDiffers() {
        // given
        brokerAdmin.states.put(FLOWS_TOPIC, new TopicState(3, 1, Map.of("cleanup.policy", "compact")));

        // when
        provisioner.apply(dataFlows(true));

        // then
        awaitLog(Level.WARN, FLOWS_TOPIC, "partition");
        assertThat(brokerAdmin.created)
                .withFailMessage(() -> "an existing topic was created again: " + brokerAdmin.created)
                .isEmpty();
    }

    @Test
    void logsTheTopicAndTheMissingCreatePermissionWithoutThrowing() {
        // given
        brokerAdmin.createError = new TopicAuthorizationException("not authorized");

        // when / then
        assertThatCode(() -> provisioner.apply(dataFlows(true))).doesNotThrowAnyException();
        awaitLog(Level.ERROR, FLOWS_TOPIC, "CREATE");
    }

    @Test
    void logsTheTopicAndTheCauseOfAnyOtherFailureWithoutThrowing() {
        // given
        brokerAdmin.createError = new IllegalStateException("broker unreachable");

        // when / then
        assertThatCode(() -> provisioner.apply(dataFlows(true))).doesNotThrowAnyException();
        awaitLog(Level.ERROR, FLOWS_TOPIC, "broker unreachable");
    }

    @Test
    void logsNoErrorWhenAnotherReplicaCreatedTheTopicFirst() {
        // given
        brokerAdmin.createError = new TopicExistsException("exists");

        // when
        assertThatCode(() -> provisioner.apply(dataFlows(true))).doesNotThrowAnyException();

        // then
        Awaitility.await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(2)).untilAsserted(() ->
                assertThat(List.copyOf(logs.list))
                        .withFailMessage(() -> "an already existing topic was logged as an error: " + logs.list)
                        .noneMatch(event -> event.getLevel() == Level.ERROR));
    }

    @Test
    void triesAgainOnTheNextSwitchOnAfterAFailure() {
        // given
        brokerAdmin.createError = new TopicAuthorizationException("not authorized");
        provisioner.apply(dataFlows(true));
        awaitLog(Level.ERROR, FLOWS_TOPIC, "CREATE");
        brokerAdmin.createError = null;

        // when
        provisioner.apply(dataFlows(false));
        provisioner.apply(dataFlows(true));

        // then
        awaitCreated();
    }

    private static DynamicConfig dataFlows(boolean enabled) {
        return DynamicConfig.empty().upsertModule(new ModuleConfig(ModuleId.DATA_FLOWS, enabled));
    }

    private void awaitCreated() {
        Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(brokerAdmin.created)
                        .withFailMessage(() -> "the flows topic was not created as expected: " + brokerAdmin.created)
                        .containsExactly(EXPECTED));
    }

    private void awaitLog(Level level, String... fragments) {
        Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(List.copyOf(logs.list))
                        .withFailMessage(() -> "no " + level + " log containing " + List.of(fragments) + ": " + logs.list)
                        .anySatisfy(event -> {
                            assertThat(event.getLevel()).isEqualTo(level);
                            assertThat(event.getFormattedMessage()).contains(fragments);
                        }));
    }
}
