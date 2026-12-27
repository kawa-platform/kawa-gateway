package io.jonasg.kawa.it;

import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.message.SaslAuthenticateRequestData;
import org.apache.kafka.common.message.SaslHandshakeRequestData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.FetchMetadata;
import org.apache.kafka.common.requests.FetchRequest;
import org.apache.kafka.common.requests.FetchResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.ResponseHeader;
import org.apache.kafka.common.requests.SaslAuthenticateRequest;
import org.apache.kafka.common.requests.SaslAuthenticateResponse;
import org.apache.kafka.common.requests.SaslHandshakeRequest;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

/// Minimal raw TCP client that drives Kafka fetch sessions over the wire (no consumer),
/// so the actual bytes the gateway forwards can be inspected without kafka-clients
/// discarding or rewriting them. Uses Fetch v11 (the version modern consumers negotiate).
final class RawFetchSession implements AutoCloseable {

    private static final short VERSION = 11;

    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;
    private int correlationId = 1;

    RawFetchSession(String bootstrap) throws IOException {
        String[] parts = bootstrap.split(":");
        int port = Integer.parseInt(parts[1]);
        Socket chosen = null;
        for (InetAddress address : InetAddress.getAllByName(parts[0])) {
            try {
                chosen = new Socket();
                chosen.connect(new InetSocketAddress(address, port), 5000);
                break;
            } catch (IOException ignored) {
            }
        }
        if (chosen == null) {
            throw new IOException("could not connect to " + bootstrap);
        }
        this.socket = chosen;
        this.socket.setSoTimeout(10_000);
        this.in = new DataInputStream(socket.getInputStream());
        this.out = new DataOutputStream(socket.getOutputStream());
        authenticate();
    }

    /// Performs the SASL handshake and PLAIN authentication over the raw socket, since RBAC
    /// is always enforced and an unauthenticated fetch is denied.
    private void authenticate() throws IOException {
        RequestHeader handshakeHeader =
                new RequestHeader(ApiKeys.SASL_HANDSHAKE, (short) 1, "kawa-raw-it", correlationId++);
        var handshake = new SaslHandshakeRequest(new SaslHandshakeRequestData().setMechanism("PLAIN"), (short) 1);
        write(handshake.serializeWithHeader(handshakeHeader));
        readResponse(ApiKeys.SASL_HANDSHAKE, (short) 1);

        RequestHeader authHeader =
                new RequestHeader(ApiKeys.SASL_AUTHENTICATE, (short) 2, "kawa-raw-it", correlationId++);
        String payload = "\u0000" + GatewayTestSupport.DEFAULT_PRINCIPAL + "\u0000" + GatewayTestSupport.DEFAULT_PASSWORD;
        var authenticate = new SaslAuthenticateRequest(
                new SaslAuthenticateRequestData().setAuthBytes(payload.getBytes(StandardCharsets.UTF_8)),
                (short) 2);
        write(authenticate.serializeWithHeader(authHeader));
        readResponse(ApiKeys.SASL_AUTHENTICATE, (short) 2);
    }

    private void write(ByteBuffer payload) throws IOException {
        out.writeInt(payload.remaining());
        out.write(payload.array(), payload.position(), payload.remaining());
        out.flush();
    }

    private void readResponse(ApiKeys apiKey, short version) throws IOException {
        int size = in.readInt();
        byte[] bytes = new byte[size];
        in.readFully(bytes);
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        short responseHeaderVersion = apiKey.responseHeaderVersion(version);
        ResponseHeader.parse(buffer, responseHeaderVersion);
        if (apiKey == ApiKeys.SASL_AUTHENTICATE) {
            SaslAuthenticateResponse response = SaslAuthenticateResponse.parse(new ByteBufferAccessor(buffer), version);
            if (response.data().errorCode() != Errors.NONE.code()) {
                throw new IOException("SASL authentication failed: " + response.data().errorMessage());
            }
        }
    }

    FetchResponse fetch(Map<TopicPartition, FetchRequest.PartitionData> toFetch, FetchMetadata metadata,
                        int maxWaitMs) throws IOException {
        return fetch(toFetch, metadata, maxWaitMs, List.of());
    }

    FetchResponse fetch(Map<TopicPartition, FetchRequest.PartitionData> toFetch, FetchMetadata metadata,
                        int maxWaitMs, List<TopicIdPartition> removed) throws IOException {
        RequestHeader header = new RequestHeader(ApiKeys.FETCH, VERSION, "kawa-raw-it", correlationId++);
        FetchRequest request = FetchRequest.Builder.forConsumer(VERSION, maxWaitMs, 1, toFetch)
                .metadata(metadata)
                .removed(removed)
                .build();
        ByteBuffer payload = request.serializeWithHeader(header);
        out.writeInt(payload.remaining());
        out.write(payload.array(), payload.position(), payload.remaining());
        out.flush();

        int size = in.readInt();
        byte[] bytes = new byte[size];
        in.readFully(bytes);
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        buffer.position(4);
        return FetchResponse.parse(new ByteBufferAccessor(buffer), VERSION);
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
