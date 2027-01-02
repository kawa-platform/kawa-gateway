package io.jonasg.kawa.it;

import org.apache.kafka.common.message.SaslAuthenticateRequestData;
import org.apache.kafka.common.message.SaslHandshakeRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.SaslAuthenticateRequest;
import org.apache.kafka.common.requests.SaslAuthenticateResponse;
import org.apache.kafka.common.requests.SaslHandshakeRequest;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/// Minimal raw TCP client that sends a request in exactly the version it was built with, without the version
/// negotiation and response handling of kafka-clients.
final class RawKafkaConnection implements AutoCloseable {

    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;
    private int correlationId = 1;

    private RawKafkaConnection(String bootstrap) throws IOException {
        String[] parts = bootstrap.split(":");
        this.socket = new Socket();
        this.socket.connect(new InetSocketAddress(parts[0], Integer.parseInt(parts[1])), 5000);
        this.socket.setSoTimeout(10_000);
        this.in = new DataInputStream(socket.getInputStream());
        this.out = new DataOutputStream(socket.getOutputStream());
    }

    /// A connection logged in as [GatewayTestSupport#DEFAULT_PRINCIPAL].
    static RawKafkaConnection authenticated(String bootstrap) throws IOException {
        return authenticated(bootstrap, GatewayTestSupport.DEFAULT_PRINCIPAL, GatewayTestSupport.DEFAULT_PASSWORD);
    }

    /// A connection logged in as `username`.
    static RawKafkaConnection authenticated(String bootstrap, String username, String password) throws IOException {
        var connection = new RawKafkaConnection(bootstrap);
        connection.authenticate(username, password);
        return connection;
    }

    /// A connection that has sent nothing yet, so is not logged in.
    static RawKafkaConnection unauthenticated(String bootstrap) throws IOException {
        return new RawKafkaConnection(bootstrap);
    }

    /// Performs the SASL handshake and PLAIN authentication over the raw socket, since RBAC
    /// is always enforced and an unauthenticated request is denied.
    private void authenticate(String username, String password) throws IOException {
        send(new SaslHandshakeRequest(new SaslHandshakeRequestData().setMechanism("PLAIN"), (short) 1));

        String payload = "\u0000" + username + "\u0000" + password;
        var authenticate = new SaslAuthenticateRequest(
                new SaslAuthenticateRequestData().setAuthBytes(payload.getBytes(StandardCharsets.UTF_8)),
                (short) 2);
        var response = (SaslAuthenticateResponse) send(authenticate);
        if (response.data().errorCode() != Errors.NONE.code()) {
            throw new IOException("SASL authentication failed: " + response.data().errorMessage());
        }
    }

    AbstractResponse send(AbstractRequest request) throws IOException {
        ApiKeys apiKey = request.apiKey();
        var header = new RequestHeader(apiKey, request.version(), "kawa-raw-it", correlationId++);
        ByteBuffer payload = request.serializeWithHeader(header);
        out.writeInt(payload.remaining());
        out.write(payload.array(), payload.position(), payload.remaining());
        out.flush();

        byte[] bytes = new byte[in.readInt()];
        in.readFully(bytes);
        return AbstractResponse.parseResponse(ByteBuffer.wrap(bytes), header);
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
