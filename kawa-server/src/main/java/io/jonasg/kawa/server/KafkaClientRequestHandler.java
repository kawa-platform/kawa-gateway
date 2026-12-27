package io.jonasg.kawa.server;

import io.jonasg.kawa.core.GatewayContext;
import io.jonasg.kawa.core.InterceptorPipeline;
import io.jonasg.kawa.core.Route;
import io.jonasg.kawa.core.ShortCircuitResult;
import io.jonasg.kawa.core.metrics.GatewayMetrics;
import io.jonasg.kawa.protocol.kafka.ApiVersionsResponseBuilder;
import io.jonasg.kawa.protocol.kafka.KafkaApiRegistry;
import io.jonasg.kawa.protocol.kafka.KafkaBodyCodec;
import io.jonasg.kawa.protocol.kafka.KafkaHeader;
import io.jonasg.kawa.protocol.kafka.KafkaClientRequest;
import io.jonasg.kawa.protocol.kafka.ResponseHeaderCodec;
import io.jonasg.kawa.virtualtopic.FetchSessionRegistry;
import io.jonasg.kawa.server.broker.BrokerClientPool;
import io.jonasg.kawa.server.broker.MetadataClient;
import io.jonasg.kawa.server.auth.AuthenticationResult;
import io.jonasg.kawa.server.auth.SaslAuthenticator;
import io.jonasg.kawa.server.netty.ClientSession;
import io.netty.buffer.ByteBuf;
import org.apache.kafka.common.message.SaslAuthenticateRequestData;
import org.apache.kafka.common.message.SaslAuthenticateResponseData;
import org.apache.kafka.common.message.SaslHandshakeRequestData;
import org.apache.kafka.common.message.SaslHandshakeResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletionStage;

/// Handles a single decoded client frame: answers ApiVersions and SASL bootstrap APIs locally,
/// otherwise runs the interceptor pipeline, routes to the right broker and forwards the request.
///
/// Enforces the listener's security protocol the way a Kafka broker does: on a `SASL_*` listener
/// only ApiVersions and the SASL APIs are allowed until the client has authenticated, and any
/// other request closes the connection; on a `PLAINTEXT` or `SSL` listener the SASL APIs are
/// answered with `ILLEGAL_SASL_STATE`.
public final class KafkaClientRequestHandler {

    private static final Logger log = LoggerFactory.getLogger(KafkaClientRequestHandler.class);

    private final KafkaBodyCodec codec;
    private final ResponseHeaderCodec responseHeaderCodec = new ResponseHeaderCodec();
    private final ApiVersionsResponseBuilder apiVersionsBuilder;
    private final InterceptorPipeline pipeline;
    private final LeaderRouter router;
    private final BrokerClientPool brokerPool;
    private final MetadataClient metadataClient;
    private final GatewayMetrics metrics;
    private final FetchSessionRegistry fetchSessions;
    private final SaslAuthenticator saslAuthenticator;

    public KafkaClientRequestHandler(
            KafkaBodyCodec codec,
            ApiVersionsResponseBuilder apiVersionsBuilder,
            InterceptorPipeline pipeline,
            LeaderRouter router,
            BrokerClientPool brokerPool,
            MetadataClient metadataClient,
            GatewayMetrics metrics,
            FetchSessionRegistry fetchSessions,
            SaslAuthenticator saslAuthenticator) {
        this.codec = codec;
        this.apiVersionsBuilder = apiVersionsBuilder;
        this.pipeline = pipeline;
        this.router = router;
        this.brokerPool = brokerPool;
        this.metadataClient = metadataClient;
        this.metrics = metrics;
        this.fetchSessions = fetchSessions;
        this.saslAuthenticator = saslAuthenticator;
    }

    public void handleRequest(
            ClientSession session,
            KafkaClientRequest request
    ) {
        long dispatchedAtNanos = System.nanoTime();
        session.requestReceived(request.correlationId());
        if (session.usesSasl() && !session.isAuthenticated() && !isSaslBootstrap(request.apiKey())) {
            rejectUnauthenticated(session, request);
            return;
        }
        switch (request.apiKey()) {
            case KafkaApiRegistry.API_VERSIONS -> handleApiVersions(session, request.header(), dispatchedAtNanos);
            case KafkaApiRegistry.SASL_HANDSHAKE -> handleSaslHandshake(session, request, dispatchedAtNanos);
            case KafkaApiRegistry.SASL_AUTHENTICATE -> handleSaslAuthenticate(session, request, dispatchedAtNanos)
                    .onSuccess(session::setPrincipal);
            default -> maybeIntercept(session, request);
        }
    }

    private static boolean isSaslBootstrap(int apiKey) {
        return apiKey == KafkaApiRegistry.API_VERSIONS
               || apiKey == KafkaApiRegistry.SASL_HANDSHAKE
               || apiKey == KafkaApiRegistry.SASL_AUTHENTICATE;
    }

    /// A Kafka broker closes a SASL connection that sends anything but the SASL bootstrap before
    /// authenticating; so does the gateway, rather than answering on the client's behalf.
    private void rejectUnauthenticated(
            ClientSession session,
            KafkaClientRequest request
    ) {
        log.warn("Closing client connection {}: unexpected {} request before SASL authentication",
                session.channel().remoteAddress(), request.apiName());
        metrics.request(request.apiName(), "rejected-unauthenticated");
        if (request.rawBody() != null) {
            request.rawBody().release();
        }
        session.close();
    }

    private void maybeIntercept(
            ClientSession session,
            KafkaClientRequest request
    ) {
        var context = new GatewayContext(session, System.nanoTime(), session.principal());
        context.listener(session.listenerName());
        context.clientHost(session.host());
        CompletionStage<Void> prepared = pipeline.prepare(context, request);
        if (prepared == null) {
            intercept(session, request, context);
            return;
        }
        // An interceptor is waiting on a lookup (e.g. governance reading a topic's current
        // configs): carry on back on this connection's event loop once it is done.
        var eventLoop = session.channel().eventLoop();
        prepared.whenComplete((_, _) -> eventLoop.execute(() -> {
            if (!session.channel().isActive()) {
                if (request.rawBody() != null) {
                    request.rawBody().release();
                }
                return;
            }
            try {
                intercept(session, request, context);
            } catch (Exception e) {
                log.warn("Error dispatching request; closing client connection", e);
                session.close();
            }
        }));
    }

    private void intercept(
            ClientSession session,
            KafkaClientRequest request,
            GatewayContext context
    ) {
        pipeline.onRequest(context, request);
        if (context.isShortCircuited()) {
            writeShortCircuit(session, request, context.shortCircuitResult(), context.receivedAtNanos());
            return;
        }
        Route route = router.route(request);
        context.route(route);
        metrics.request(request.apiName(), "routed");

        session.requestInFlight();
        brokerPool.forBroker(session, route.brokerId()).send(session, context, request);
    }

    private void handleApiVersions(
            ClientSession session,
            KafkaHeader header,
            long dispatchedAtNanos
    ) {
        short requestVersion = header.apiVersion();
        var result = apiVersionsBuilder.build(requestVersion, metadataClient.brokerRanges());
        short responseHeaderVersion = KafkaHeader.of(
                        KafkaApiRegistry.API_VERSIONS, result.responseVersion(), header.correlationId(), null)
                .responseHeaderVersion();

        ByteBuf out = session.channel().alloc().buffer();
        responseHeaderCodec.encode(out, responseHeaderVersion, header.correlationId());
        codec.encodeResponse(result.responseVersion(), result.data(), out);
        session.writeResponse(header.correlationId(), out);
        metrics.recordLocalLatency("ApiVersions", System.nanoTime() - dispatchedAtNanos);
        metrics.request("ApiVersions", "answered-locally");
        metrics.response("ApiVersions", "ok");
    }

    /// Answers SaslHandshake locally, the way a real broker does: the gateway decides whether
    /// the requested mechanism is supported and writes the response itself - no broker round
    /// trip. The response version mirrors the request version.
    private void handleSaslHandshake(
            ClientSession session,
            KafkaClientRequest request,
            long dispatchedAtNanos
    ) {
        var data = (SaslHandshakeRequestData) request.body();
        log.info("SaslHandshake request from {}: mechanism={}", session, data.mechanism());

        var response = session.usesSasl()
                ? saslAuthenticator.handleHandshake(session, data)
                : new SaslHandshakeResponseData().setErrorCode(Errors.ILLEGAL_SASL_STATE.code());
        short version = request.apiVersion();
        short responseHeaderVersion = KafkaHeader.of(
                        KafkaApiRegistry.SASL_HANDSHAKE, version, request.correlationId(), null)
                .responseHeaderVersion();

        ByteBuf out = session.channel().alloc().buffer();
        responseHeaderCodec.encode(out, responseHeaderVersion, request.correlationId());
        codec.encodeResponse(version, response, out);
        session.writeResponse(request.correlationId(), out);
        metrics.recordLocalLatency("SaslHandshake", System.nanoTime() - dispatchedAtNanos);
        metrics.request("SaslHandshake", "answered-locally");
        metrics.response("SaslHandshake", "ok");
    }

    /// Answers SaslAuthenticate locally by validating the supplied auth bytes against the
    /// gateway's own user directory.
    private AuthenticationResult handleSaslAuthenticate(
            ClientSession session,
            KafkaClientRequest request,
            long dispatchedAtNanos
    ) {
        var requestData = (SaslAuthenticateRequestData) request.body();

        log.info("SaslAuthenticate request from {}: {} auth bytes", session, requestData.authBytes().length);

        AuthenticationResult result = session.usesSasl()
                ? saslAuthenticator.handleAuthenticate(session, requestData)
                : new AuthenticationResult.Failure(new SaslAuthenticateResponseData()
                        .setErrorCode(Errors.ILLEGAL_SASL_STATE.code())
                        .setErrorMessage("SASL is not enabled on this " + session.securityProtocol() + " listener"));
        var response = result.response();
        short version = request.apiVersion();
        short responseHeaderVersion = KafkaHeader.of(
                        KafkaApiRegistry.SASL_AUTHENTICATE, version, request.correlationId(), null)
                .responseHeaderVersion();

        ByteBuf out = session.channel().alloc().buffer();
        responseHeaderCodec.encode(out, responseHeaderVersion, request.correlationId());
        codec.encodeResponse(version, response, out);
        session.writeResponse(request.correlationId(), out);
        metrics.recordLocalLatency("SaslAuthenticate", System.nanoTime() - dispatchedAtNanos);
        metrics.request("SaslAuthenticate", "answered-locally");
        metrics.response("SaslAuthenticate", result instanceof AuthenticationResult.Failure ? "error" : "ok");
        return result;
    }

    private void writeShortCircuit(
            ClientSession session,
            KafkaClientRequest request,
            ShortCircuitResult result,
            long receivedAtNanos
    ) {
        short responseHeaderVersion = KafkaHeader.of(
                        result.apiKey(), result.apiVersion(), request.correlationId(), null)
                .responseHeaderVersion();

        ByteBuf out = session.channel().alloc().buffer();
        responseHeaderCodec.encode(out, responseHeaderVersion, request.correlationId());
        codec.encodeResponse(result.apiVersion(), result.body(), out);
        session.writeResponse(request.correlationId(), out);
        metrics.recordLocalLatency(request.apiName(), System.nanoTime() - receivedAtNanos);
        metrics.request(request.apiName(), "short-circuited");
        metrics.response(request.apiName(), "ok");
    }

    public void sessionClosed(ClientSession session) {
        brokerPool.closeSession(session);
        fetchSessions.sessionClosed(session);
        saslAuthenticator.sessionClosed(session);
    }
}
