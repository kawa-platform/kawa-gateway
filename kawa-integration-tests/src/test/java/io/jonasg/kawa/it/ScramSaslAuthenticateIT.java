package io.jonasg.kawa.it;

import io.jonasg.kawa.config.AclConfig;
import io.jonasg.kawa.config.AuthConfig;
import io.jonasg.kawa.config.GroupConfig;
import io.jonasg.kawa.config.RbacConfig;
import io.jonasg.kawa.config.ResourceConfig;
import io.jonasg.kawa.config.RoleConfig;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.message.SaslAuthenticateRequestData;
import org.apache.kafka.common.message.SaslHandshakeRequestData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.SaslAuthenticateRequest;
import org.apache.kafka.common.requests.SaslAuthenticateResponse;
import org.apache.kafka.common.requests.SaslHandshakeRequest;
import org.apache.kafka.common.requests.SaslHandshakeResponse;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.common.security.scram.internals.ScramMechanism;
import org.apache.kafka.common.security.scram.internals.ScramSaslClient;
import org.junit.jupiter.api.Test;

import javax.security.auth.callback.Callback;
import javax.security.auth.callback.NameCallback;
import javax.security.auth.callback.PasswordCallback;
import javax.security.auth.callback.UnsupportedCallbackException;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/// Wire-level check that the gateway runs the real SCRAM challenge-response exchange over a
/// raw connection: a client-side `ScramSaslClient` drives the exchange through `SaslAuthenticate`
/// frames and completes with a verified server signature.
class ScramSaslAuthenticateIT extends GatewayTestSupport {

    @Override
    protected AuthConfig authConfig() {
        return new AuthConfig(
                Set.of("SCRAM-SHA-256"),
                Map.of("alice", client("SCRAM-SHA-256", "secret")));
    }

    @Override
    protected RbacConfig rbacConfig() {
        var role = new RoleConfig(List.of(
                new AclConfig(new ResourceConfig(ResourceType.TOPIC, "", PatternType.PREFIXED), AclOperation.ALL),
                new AclConfig(new ResourceConfig(ResourceType.GROUP, "", PatternType.PREFIXED), AclOperation.ALL),
                new AclConfig(new ResourceConfig(ResourceType.CLUSTER, null), AclOperation.ALL)));
        return new RbacConfig(
                Map.of("allow-all", role),
                Map.of("scram-it", new GroupConfig(List.of("alice"), List.of("allow-all"))));
    }

    @Test
    void scramExchangeOverRawSocket() throws Exception {
        // given
        try (var connection = RawKafkaConnection.unauthenticated(gatewayBootstrap)) {
            var handshake = sendHandshake(connection, "SCRAM-SHA-256");
            assertThat(handshake.data().errorCode()).isEqualTo(Errors.NONE.code());

            var client = scramClient("alice", "secret");

            // when — client-first, expect server-first challenge
            var first = sendAuthenticate(connection, client.evaluateChallenge(new byte[0]));
            assertThat(first.data().errorCode()).isEqualTo(Errors.NONE.code());
            assertThat(first.data().authBytes()).isNotEmpty();
            byte[] clientFinal = client.evaluateChallenge(first.data().authBytes());

            // when — client-final, expect server-final signature
            var second = sendAuthenticate(connection, clientFinal);
            assertThat(second.data().errorCode()).isEqualTo(Errors.NONE.code());
            assertThat(second.data().authBytes()).isNotEmpty();

            // then — the client verifies the server signature and completes
            client.evaluateChallenge(second.data().authBytes());
            assertThat(client.isComplete()).isTrue();
        }
    }

    @Test
    void scramWrongPasswordOverRawSocket() throws Exception {
        // given
        try (var connection = RawKafkaConnection.unauthenticated(gatewayBootstrap)) {
            sendHandshake(connection, "SCRAM-SHA-256");

            var client = scramClient("alice", "wrong");

            // when — client-first, expect server-first challenge
            var first = sendAuthenticate(connection, client.evaluateChallenge(new byte[0]));
            assertThat(first.data().errorCode()).isEqualTo(Errors.NONE.code());
            byte[] clientFinal = client.evaluateChallenge(first.data().authBytes());

            // when — client-final with wrong password
            var second = sendAuthenticate(connection, clientFinal);

            // then
            assertThat(second.data().errorCode()).isEqualTo(Errors.SASL_AUTHENTICATION_FAILED.code());
            assertThat(second.data().errorMessage()).contains("Invalid username or password");
        }
    }

    private static ScramSaslClient scramClient(String username, String password) throws Exception {
        return new ScramSaslClient(ScramMechanism.SCRAM_SHA_256, callbacks -> {
            for (Callback callback : callbacks) {
                if (callback instanceof NameCallback nameCallback) {
                    nameCallback.setName(username);
                } else if (callback instanceof PasswordCallback passwordCallback) {
                    passwordCallback.setPassword(password.toCharArray());
                } else {
                    throw new UnsupportedCallbackException(callback);
                }
            }
        });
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
            byte[] authBytes
    ) throws Exception {
        var request = new SaslAuthenticateRequest(
                new SaslAuthenticateRequestData().setAuthBytes(authBytes),
                (short) 2);
        return (SaslAuthenticateResponse) connection.send(request);
    }
}
