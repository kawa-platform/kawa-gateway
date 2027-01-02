package io.jonasg.kawa.it;

import io.jonasg.kawa.config.AuthConfig;
import org.apache.kafka.common.message.SaslAuthenticateRequestData;
import org.apache.kafka.common.message.SaslHandshakeRequestData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.SaslAuthenticateRequest;
import org.apache.kafka.common.requests.SaslAuthenticateResponse;
import org.apache.kafka.common.requests.SaslHandshakeRequest;
import org.apache.kafka.common.requests.SaslHandshakeResponse;
import org.junit.jupiter.api.Test;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

/// Wire-level check that the gateway answers SaslAuthenticate locally after a successful
/// handshake, instead of dropping the request.
class SaslAuthenticateIT extends GatewayTestSupport {

    @Override
    protected AuthConfig authConfig() {
        return new AuthConfig(
                java.util.Set.of("PLAIN"),
                java.util.Map.of("alice", client("PLAIN", "secret")));
    }

    @Test
    void gatewayAuthenticatesKnownUserWithCorrectPassword() throws Exception {
        // given
        try (var connection = RawKafkaConnection.unauthenticated(gatewayBootstrap)) {
            sendHandshake(connection, "PLAIN");

            // when
            var response = sendAuthenticate(connection, "\u0000alice\u0000secret");

            // then
            assertThat(response.data().errorCode()).isEqualTo(Errors.NONE.code());
        }
    }

    @Test
    void gatewayRejectsWrongPasswordWithSaslAuthenticationFailed() throws Exception {
        // given
        try (var connection = RawKafkaConnection.unauthenticated(gatewayBootstrap)) {
            sendHandshake(connection, "PLAIN");

            // when
            var response = sendAuthenticate(connection, "\u0000alice\u0000wrong");

            // then
            assertThat(response.data().errorCode()).isEqualTo(Errors.SASL_AUTHENTICATION_FAILED.code());
            assertThat(response.data().errorMessage()).contains("Invalid username or password");
        }
    }

    private SaslHandshakeResponse sendHandshake(
            RawKafkaConnection connection,
            String mechanism
    ) throws Exception {
        var request = new SaslHandshakeRequest(new SaslHandshakeRequestData().setMechanism(mechanism), (short) 1);
        return (SaslHandshakeResponse) connection.send(request);
    }

    private SaslAuthenticateResponse sendAuthenticate(
            RawKafkaConnection connection,
            String plainPayload
    ) throws Exception {
        var request = new SaslAuthenticateRequest(
                new SaslAuthenticateRequestData().setAuthBytes(plainPayload.getBytes(UTF_8)),
                (short) 2);
        return (SaslAuthenticateResponse) connection.send(request);
    }
}
