package io.jonasg.kawa.it;

import io.jonasg.kawa.config.AuthConfig;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.SaslHandshakeRequestData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.requests.SaslHandshakeRequest;
import org.apache.kafka.common.requests.SaslHandshakeResponse;
import org.junit.jupiter.api.Test;

import java.io.EOFException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

/// Wire-level check that the gateway answers SaslHandshake itself, the way a real broker does,
/// instead of forwarding it on or dropping it. A raw client sends a SaslHandshake exactly as a
/// real Kafka client library would, and this reads back and decodes the real response bytes:
/// no log lines, no help from the gateway's internals, only what a client actually sees on the
/// wire.
///
/// Covers both directions a real broker handles: a supported mechanism gets
/// `NONE` plus the full mechanism list, an unsupported one gets
/// `UNSUPPORTED_SASL_MECHANISM` plus that same list, so the client knows what it can
/// retry with either way.
///
/// Supersedes the old `SaslLoggingIT`, which only checked that a request was logged
/// and deliberately ignored the response. Today the gateway still only logs and then drops the
/// request without answering at all, so both tests below fail on the read timeout until the
/// handshake is actually answered locally.
class SaslHandshakeIT extends GatewayTestSupport {

    @Override
    protected AuthConfig authConfig() {
        return new AuthConfig(
                java.util.Set.of("PLAIN"),
                java.util.Map.of("alice", client("PLAIN", "secret")));
    }

    @Test
    void gatewayAnswersHandshakeLocallyForASupportedMechanism() throws Exception {
        var response = sendHandshake("PLAIN");

        assertThat(response.data().errorCode())
                .describedAs("PLAIN is a mechanism the gateway supports")
                .isEqualTo(Errors.NONE.code());
        assertThat(response.data().mechanisms())
                .describedAs("a real broker lists every mechanism it supports, not just the one asked for")
                .contains("PLAIN");
    }

    @Test
    void gatewayAnswersHandshakeLocallyInsteadOfDroppingOrForwardingIt() throws Exception {
        var response = sendHandshake("definitely-not-a-real-mechanism");

        assertThat(response.data().errorCode())
                .describedAs("no real deployment will ever configure this mechanism")
                .isEqualTo(Errors.UNSUPPORTED_SASL_MECHANISM.code());
        assertThat(response.data().mechanisms())
                .describedAs("a real broker still lists what it does support, so the client can retry")
                .isNotEmpty();
    }

    @Test
    void gatewayClosesTheConnectionOnARequestBeforeSaslAuthentication() throws Exception {
        try (var connection = RawKafkaConnection.unauthenticated(gatewayBootstrap)) {
            var request = new MetadataRequest(new MetadataRequestData().setTopics(null), (short) 12);

            assertThatExceptionOfType(EOFException.class)
                    .describedAs("a broker's SASL listener closes a connection that skips authentication, without answering")
                    .isThrownBy(() -> connection.send(request));
        }
    }

    private SaslHandshakeResponse sendHandshake(String mechanism) throws Exception {
        try (var connection = RawKafkaConnection.unauthenticated(gatewayBootstrap)) {
            var request = new SaslHandshakeRequest(new SaslHandshakeRequestData().setMechanism(mechanism), (short) 1);
            return (SaslHandshakeResponse) connection.send(request);
        }
    }
}
