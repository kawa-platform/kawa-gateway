package io.jonasg.kawa.server.broker;

import io.jonasg.kawa.core.GatewayContext;
import io.jonasg.kawa.protocol.kafka.KafkaHeader;
import io.jonasg.kawa.server.netty.ClientSession;

import java.util.concurrent.ScheduledFuture;

/// A request forwarded to a broker whose response is still expected.
public final class PendingRequest {

    private static final long NOT_SENT = Long.MIN_VALUE;

    private final ClientSession session;
    private final GatewayContext context;
    private final KafkaHeader requestHeader;
    private final int brokerCorrelationId;
    private final ScheduledFuture<?> timeoutTask;
    /// Written on the broker's event loop once the request is on the socket, read on the same loop when
    /// the response arrives; volatile so the hand-off is safe regardless.
    private volatile long sentAtNanos = NOT_SENT;

    /// @param session             client connection to write the response back to
    /// @param context             the request's gateway context (metrics, route, timings)
    /// @param requestHeader       the client's original header (api key, version, correlation id)
    /// @param brokerCorrelationId correlation id used on the broker connection
    /// @param timeoutTask         scheduled timeout; cancelled when the response arrives
    public PendingRequest(
            ClientSession session,
            GatewayContext context,
            KafkaHeader requestHeader,
            int brokerCorrelationId,
            ScheduledFuture<?> timeoutTask) {
        this.session = session;
        this.context = context;
        this.requestHeader = requestHeader;
        this.brokerCorrelationId = brokerCorrelationId;
        this.timeoutTask = timeoutTask;
    }

    public ClientSession session() {
        return session;
    }

    public GatewayContext context() {
        return context;
    }

    public KafkaHeader requestHeader() {
        return requestHeader;
    }

    public int brokerCorrelationId() {
        return brokerCorrelationId;
    }

    public ScheduledFuture<?> timeoutTask() {
        return timeoutTask;
    }

    /// Marks the request as handed to the broker socket, at `nanos` (`System.nanoTime()`).
    void sentAt(long nanos) {
        sentAtNanos = nanos;
    }

    /// Time from the request being handed to the broker socket until `receivedAtNanos`, or -1 when the
    /// write has not completed (or failed), so the broker's share is unknown.
    long brokerNanos(long receivedAtNanos) {
        long sent = sentAtNanos;
        return sent == NOT_SENT ? -1 : receivedAtNanos - sent;
    }

    public short apiKey() {
        return requestHeader.apiKey();
    }

    public short apiVersion() {
        return requestHeader.apiVersion();
    }

    public String apiName() {
        return requestHeader.apiName();
    }

    public short responseHeaderVersion() {
        return requestHeader.responseHeaderVersion();
    }
}
