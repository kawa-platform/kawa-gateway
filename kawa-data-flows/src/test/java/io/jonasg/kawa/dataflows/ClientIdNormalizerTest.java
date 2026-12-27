package io.jonasg.kawa.dataflows;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;

class ClientIdNormalizerTest {

    @ParameterizedTest
    @CsvSource({
            "checkout-svc-1, checkout-svc",
            "checkout-svc-42, checkout-svc",
            "analytics-svc-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11, analytics-svc",
            "analytics-svc-0F8C1E2A-5B1D-4C3E-9A77-2D4B6E8F0A11, analytics-svc",
            "analytics-svc-3-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11, analytics-svc",
            "analytics-svc, analytics-svc",
            "kafka-producer-1, kafka-producer",
            "consumer-service, consumer-service",
            "s3-sink, s3-sink",
    })
    void stripsGeneratedSuffixes(String clientId, String application) {
        // when / then
        assertThat(ClientIdNormalizer.normalize(clientId))
                .isEqualTo(application);
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {
            "rdkafka", "producer-1", "producer-3", "consumer-orders-group-1", "consumer-g-12", "adminclient-1",
            "sarama", "kgo", "franz-go"
    })
    void leavesLibraryDefaultsUnidentified(String clientId) {
        // when / then
        assertThat(ClientIdNormalizer.normalize(clientId))
                .withFailMessage(() -> "client id '" + clientId + "' was taken as an application name")
                .isNull();
    }

    @ParameterizedTest
    @CsvSource({
            "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11-StreamThread-1-consumer, billing",
            "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11-StreamThread-12-restore-consumer, billing",
            "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11-StreamThread-2-producer, billing",
            "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11-StreamThread-2-0_3-producer, billing",
            "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11-StreamThread-2-12_11-producer, billing",
            "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11-GlobalStreamThread, billing",
            "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11-GlobalStreamThread-global-consumer, billing",
            "billing-0f8c1e2a-5b1d-4c3e-9a77-2d4b6e8f0a11-admin, billing",
            "billing-v2-0F8C1E2A-5B1D-4C3E-9A77-2D4B6E8F0A11-StreamThread-1-consumer, billing-v2",
    })
    void namesTheClientsOfAStreamsApplicationAfterIt(String clientId, String application) {
        // when / then
        assertThat(ClientIdNormalizer.normalize(clientId))
                .isEqualTo(application);
    }

    /// An application that sets `client.id` has its Streams clients named after it, without a process id.
    @ParameterizedTest
    @CsvSource({
            "billing-StreamThread-1-consumer, billing",
            "billing-StreamThread-12-restore-consumer, billing",
            "billing-StreamThread-2-producer, billing",
            "billing-StreamThread-2-0_3-producer, billing",
            "billing-GlobalStreamThread, billing",
            "billing-GlobalStreamThread-global-consumer, billing",
    })
    void namesTheClientsOfAStreamsApplicationWithItsOwnClientId(String clientId, String application) {
        // when / then
        assertThat(ClientIdNormalizer.normalize(clientId))
                .isEqualTo(application);
    }

    @ParameterizedTest
    @CsvSource({
            "connector-consumer-orders-sink-0, orders-sink",
            "connector-consumer-orders-sink-12, orders-sink",
            "connector-producer-orders-source-0, orders-source",
            "connector-dlq-producer-orders-sink-2, orders-sink",
            "connector-consumer-s3-sink-2-0, s3-sink-2",
    })
    void namesTheClientsOfAConnectorAfterIt(String clientId, String application) {
        // when / then
        assertThat(ClientIdNormalizer.normalize(clientId))
                .isEqualTo(application);
    }

    @ParameterizedTest
    @CsvSource({
            "connector-service, connector-service",
            "connector-hub-3, connector-hub",
            "connector-consumer-orders-sink, connector-consumer-orders-sink",
            "StreamThread-monitor, StreamThread-monitor",
            "billing-admin, billing-admin",
            "my-admin, my-admin",
    })
    void leavesAPlainClientIdThatOnlyResemblesThose(String clientId, String application) {
        // when / then
        assertThat(ClientIdNormalizer.normalize(clientId))
                .isEqualTo(application);
    }
}
