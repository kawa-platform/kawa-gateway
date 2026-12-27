package io.jonasg.kawa.http;

import io.jonasg.kawa.config.AdminAuthConfig;
import io.jonasg.kawa.config.AdminConfig;
import io.jonasg.kawa.config.CorsConfig;
import io.jonasg.kawa.config.DynamicConfig;
import io.jonasg.kawa.config.GovernanceConfig;
import io.jonasg.kawa.core.cluster.BrokerNode;
import io.jonasg.kawa.core.cluster.MetadataCache;
import io.jonasg.kawa.core.cluster.MetadataRefresher;
import io.jonasg.kawa.core.cluster.MetadataSnapshot;
import io.jonasg.kawa.core.cluster.PartitionMetadata;
import io.jonasg.kawa.core.cluster.TopicMetadata;
import io.jonasg.kawa.dataflows.FlowGraphStore;
import io.jonasg.kawa.governance.GovernancePolicy;
import io.jonasg.kawa.http.authentication.AuthenticationProviderRegistry;
import io.jonasg.kawa.http.authentication.builtin.BuiltInAuthenticationPlugin;
import io.jonasg.kawa.http.web.Router;
import io.jonasg.kawa.plugin.KawaPlugin;
import io.jonasg.kawa.test.FakeBrokerAdmin;
import io.jonasg.kawa.test.FakeSchemaRegistries;
import io.jonasg.kawa.test.TestSigningKeys;
import io.jonasg.kawa.virtualtopic.VirtualTopicManager;
import io.jonasg.kawa.virtualtopic.filter.SchemaRegistries;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;

/// Shared setup for the admin HTTP slice tests: boots a real [AdminHttpServer] on an ephemeral
/// port wired to in-memory fakes, and sends real HTTP requests through the full Netty pipeline.
/// The slice tests assert the JSON wire format the admin UI consumes, so they exercise the
/// server bootstrap, routing, serialization and CORS handling - not just the plain handlers.
public abstract class AdminHttpSliceTestBase {

    protected VirtualTopicManager virtualTopics = new VirtualTopicManager(Map.of());
    protected MetadataCache cache = new MetadataCache();
    protected FakeDynamicConfigRepository repository = new FakeDynamicConfigRepository(DynamicConfig.empty());
    protected GovernancePolicy governance = new GovernancePolicy(new GovernanceConfig(null));
    protected FakeBrokerAdmin brokerAdmin = new FakeBrokerAdmin();
    /// How long a topic creation waits for the created topic to show in [#cache].
    protected Duration topicVisibilityTimeout = Duration.ofSeconds(5);
    /// Refreshes [#cache] like the broker would: afterwards it also holds every topic [#brokerAdmin]
    /// created.
    protected MetadataRefresher metadataRefresher = () -> {
        showCreatedTopics();
        return CompletableFuture.completedFuture(null);
    };
    /// Present by default, so Avro virtual topics are accepted; [SchemaRegistries#NONE] for a cluster without one.
    protected SchemaRegistries schemaRegistries = FakeSchemaRegistries.PRESENT;
    /// The time [#flowGraph] believes it is.
    protected static final Instant FLOWS_NOW = Instant.parse("2026-12-15T12:00:00Z");
    /// The flow graph the server reads; fill it with [FlowRecordMother].
    protected FlowGraphStore flowGraph = new FlowGraphStore(Clock.fixed(FLOWS_NOW, ZoneOffset.UTC), () -> Duration.ofDays(30));
    protected CorsConfig cors;
    protected AdminAuthConfig auth = AdminAuthConfig.none();
    /// The default `admin.publicUrl`, and so the `oauth` provider's token issuer.
    protected static final String PUBLIC_URL = "https://kawa.example.com";
    /// `admin.publicUrl`; `null` derives it from the bind address (with the ephemeral port `0`).
    protected @Nullable String publicUrl = PUBLIC_URL;
    protected AuthenticationProviderRegistry authenticationProviders = registryOf(new BuiltInAuthenticationPlugin());
    /// The environment the server sees, e.g. `KAWA_ADMIN_RESET`.
    protected Map<String, String> env = Map.of();

    private @Nullable AdminServices services;
    private @Nullable AdminHttpServer server;
    /// Further gateway instances started by [#startAnotherServer()], stopped after each test.
    private final List<AutoCloseable> otherInstances = new ArrayList<>();
    private final HttpClient client = HttpClient.newHttpClient();

    protected @Nullable AdminHttpServer server() {
        return server;
    }

    @AfterEach
    void tearDown() throws Exception {
        for (AutoCloseable instance : otherInstances) {
            instance.close();
        }
        if (server != null) {
            server.stop();
        }
        if (services != null) {
            services.close();
        }
    }

    /// Boots the server with the current fakes. Call after configuring the fields.
    protected void startServer() throws InterruptedException {
        startServer(_ -> {
        });
    }

    /// Like [#startServer()], with `routes` registered on the router before the server starts.
    protected void startServer(Consumer<Router> routes) throws InterruptedException {
        services = createServices();
        server = new AdminHttpServer(new AdminConfig(true, "127.0.0.1", 0, cors, auth, publicUrl), services, authenticationProviders);
        routes.accept(server.router());
        server.start();
    }

    /// Boots another gateway instance with the current fakes, sharing [#repository] with the one
    /// [#startServer()] started, as replicas share the config topic. Reach it with
    /// [#send(AdminHttpServer, String, String, String, Map)].
    protected AdminHttpServer startAnotherServer() throws InterruptedException {
        var otherServices = createServices();
        var other = new AdminHttpServer(new AdminConfig(true, "127.0.0.1", 0, cors, auth, publicUrl), otherServices, authenticationProviders);
        other.start();
        otherInstances.add(() -> {
            other.stop();
            otherServices.close();
        });
        return other;
    }

    private AdminServices createServices() {
        return AdminServices.create(virtualTopics, cache, metadataRefresher, topicVisibilityTimeout, repository,
                governance, brokerAdmin, schemaRegistries, flowGraph, auth, publicUrl, env::get);
    }

    /// Sends a request to the running server and returns the response. A `null` body sends a
    /// request without a body.
    protected HttpResponse<String> send(String method, String path, String body) throws Exception {
        return send(method, path, body, Map.of());
    }

    protected HttpResponse<String> send(String method, String path) throws Exception {
        return send(method, path, null, Map.of());
    }

    /// Sends a request with extra headers to the running server and returns the response.
    protected HttpResponse<String> send(
            String method,
            String path,
            @Nullable String body,
            Map<String, String> headers
    ) throws Exception {
        return send(server, method, path, body, headers);
    }

    /// Like [#send(String, String, String, Map)], to the gateway instance `target`.
    protected HttpResponse<String> send(
            AdminHttpServer target,
            String method,
            String path,
            @Nullable String body,
            Map<String, String> headers
    ) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(
                URI.create("http://127.0.0.1:" + target.boundPort() + path));
        headers.forEach(builder::header);
        if (body == null) {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            builder.method(method, HttpRequest.BodyPublishers.ofString(body));
        }
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    protected static final String LOGIN_URL = "http://localhost:5173/admin/login";
    protected static final String REDIRECT_URI = "http://localhost:5173/admin/auth/callback";

    /// Switches the server to be started to `admin.auth.type: oauth`, with the bootstrap user
    /// `admin@kawa` / `s3cret` and the [TestSigningKeys#SEC1_P256] signing key. The bootstrap user is
    /// seeded only when the repository holds no admin users.
    protected void enableOAuth() {
        enableOAuth(new AdminAuthConfig.BootstrapUser("admin@kawa", "s3cret"));
    }

    /// Like [#enableOAuth()], with `bootstrapUser` instead (`null` for none).
    protected void enableOAuth(AdminAuthConfig.@Nullable BootstrapUser bootstrapUser) {
        enableOAuth(bootstrapUser, Map.of());
    }

    /// Like [#enableOAuth()], with `extraSettings` added to the provider's settings.
    protected void enableOAuthWith(Map<String, String> extraSettings) {
        enableOAuth(new AdminAuthConfig.BootstrapUser("admin@kawa", "s3cret"), extraSettings);
    }

    private void enableOAuth(AdminAuthConfig.@Nullable BootstrapUser bootstrapUser, Map<String, String> extraSettings) {
        var settings = new HashMap<String, Object>(Map.of(
                "signingKey", TestSigningKeys.SEC1_P256,
                "loginUrl", LOGIN_URL, "redirectUris", REDIRECT_URI));
        settings.putAll(extraSettings);
        auth = new AdminAuthConfig("oauth", bootstrapUser, settings);
    }

    /// A registry holding the providers the given plugins register, as the gateway's plugin loader
    /// would build it.
    protected static AuthenticationProviderRegistry registryOf(KawaPlugin... plugins) {
        var registry = new AuthenticationProviderRegistry();
        for (KawaPlugin plugin : plugins) {
            plugin.register(registry::register);
        }
        return registry;
    }

    /// `GET /oauth/authorize` for kawa studio with a PKCE challenge for `verifier`.
    protected HttpResponse<String> authorize(String verifier) throws Exception {
        return authorize("kawa-studio", REDIRECT_URI, verifier);
    }

    /// `GET /oauth/authorize` for the OAuth client `clientId` with a PKCE challenge for `verifier`.
    protected HttpResponse<String> authorize(String clientId, String redirectUri, String verifier) throws Exception {
        return send("GET", "/oauth/authorize?response_type=code&client_id=" + encode(clientId) + "&state=xyz"
                + "&redirect_uri=" + encode(redirectUri)
                + "&code_challenge=" + codeChallenge(verifier) + "&code_challenge_method=S256");
    }

    /// `POST /oauth/login` as the login UI does it.
    protected HttpResponse<String> loginWithChallenge(String challenge, String username, String password) throws Exception {
        return send("POST", "/oauth/login", JsonMapper.builder().build().writeValueAsString(Map.of(
                        "login_challenge", challenge, "username", username, "password", password)),
                Map.of("Content-Type", "application/json"));
    }

    /// Runs the whole authorization code flow with PKCE, as kawa studio and the browser do, and returns
    /// the token endpoint's response.
    protected HttpResponse<String> signIn(String username, String password) throws Exception {
        return signIn("kawa-studio", REDIRECT_URI, username, password);
    }

    /// Like [#signIn(String, String)], through the OAuth client `clientId` redirecting to `redirectUri`.
    protected HttpResponse<String> signIn(String clientId, String redirectUri, String username, String password) throws Exception {
        String verifier = "verifier-" + UUID.randomUUID() + "-" + UUID.randomUUID();
        String challenge = queryParam(authorize(clientId, redirectUri, verifier).headers().firstValue("Location").orElseThrow(),
                "login_challenge");
        var login = loginWithChallenge(challenge, username, password);
        if (login.statusCode() != 200) {
            return login;
        }
        String redirectTo = JsonMapper.builder().build().readTree(login.body()).get("redirect_to").asString();
        return send("POST", "/oauth/token", "grant_type=authorization_code&client_id=" + encode(clientId)
                        + "&code=" + encode(queryParam(redirectTo, "code"))
                        + "&redirect_uri=" + encode(redirectUri) + "&code_verifier=" + verifier,
                Map.of("Content-Type", "application/x-www-form-urlencoded"));
    }

    /// Signs in and returns the access token.
    protected String login(String username, String password) throws Exception {
        var response = signIn(username, password);
        if (response.statusCode() != 200) {
            throw new AssertionError("login as '" + username + "' failed: " + response.body());
        }
        return JsonMapper.builder().build().readTree(response.body()).get("access_token").asString();
    }

    protected static String queryParam(String url, String name) {
        return Arrays.stream(URI.create(url).getRawQuery().split("&"))
                .map(pair -> pair.split("=", 2))
                .filter(pair -> pair[0].equals(name))
                .map(pair -> URLDecoder.decode(pair[1], StandardCharsets.UTF_8))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no " + name + " in " + url));
    }

    private static String codeChallenge(String verifier) throws Exception {
        byte[] digest = MessageDigest.getInstance("SHA-256").digest(verifier.getBytes(StandardCharsets.US_ASCII));
        return Base64.getUrlEncoder().withoutPadding().encodeToString(digest);
    }

    protected static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    /// An oauth admin auth config with the operator client enabled (secret `operator-secret`).
    protected static AdminAuthConfig operatorAuth() {
        return new AdminAuthConfig("oauth", new AdminAuthConfig.BootstrapUser("admin@kawa", "s3cret"), Map.of(
                "signingKey", TestSigningKeys.SEC1_P256,
                "loginUrl", LOGIN_URL, "redirectUris", REDIRECT_URI,
                "operatorSecret", "operator-secret"));
    }

    /// An access token of `kawa-operator` acting as itself, through the client credentials grant.
    protected String operatorToken() throws Exception {
        var response = send("POST", "/oauth/token", "grant_type=client_credentials", operatorBasic());
        assertThat(response).hasStatusCode(200);
        return JsonMapper.builder().build().readTree(response.body()).get("access_token").asString();
    }

    private static Map<String, String> operatorBasic() {
        return Map.of("Authorization", "Basic " + Base64.getEncoder().encodeToString(
                "kawa-operator:operator-secret".getBytes(StandardCharsets.UTF_8)),
                "Content-Type", "application/x-www-form-urlencoded");
    }

    /// An access token of `kawa-operator` acting as `principal`, through the token exchange grant.
    protected String delegatedToken(String principal) throws Exception {
        var basic = operatorBasic();
        String operatorToken = operatorToken();
        var exchangeResp = send("POST", "/oauth/token",
                "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Atoken-exchange"
                        + "&subject_token=" + operatorToken
                        + "&subject_token_type=urn%3Aietf%3Aparams%3Aoauth%3Atoken-type%3Aaccess_token"
                        + "&requested_subject=" + URLEncoder.encode(principal, StandardCharsets.UTF_8),
                basic);
        assertThat(exchangeResp).hasStatusCode(200);
        return JsonMapper.builder().build().readTree(exchangeResp.body()).get("access_token").asString();
    }

    /// The `Authorization` header carrying `token`.
    protected static Map<String, String> bearer(String token) {
        return Map.of("Authorization", "Bearer " + token);
    }

    /// Adds every topic [#brokerAdmin] created to [#cache], keeping what it already holds.
    private void showCreatedTopics() {
        Map<String, TopicMetadata> topics = new HashMap<>();
        cache.topics().forEach(topic -> topics.put(topic.name(), topic));
        brokerAdmin.created.forEach(spec -> topics.putIfAbsent(spec.name(),
                topic(spec.name(), Math.max(spec.partitions(), 1), Math.max(spec.replicationFactor(), 1))));
        cache.update(MetadataSnapshot.of(
                topics,
                cache.brokers().stream().collect(Collectors.toMap(BrokerNode::id, broker -> broker)),
                "test-cluster"));
    }

    /// A metadata cache holding the given topics, mirroring a broker snapshot.
    protected static MetadataCache cacheWith(TopicMetadata... topics) {
        var cache = new MetadataCache();
        Map<String, TopicMetadata> topicMap = new HashMap<>();
        for (TopicMetadata topic : topics) {
            topicMap.put(topic.name(), topic);
        }
        cache.update(MetadataSnapshot.of(
                topicMap,
                Map.of(1, BrokerNode.of(1, "localhost", 9092, null)),
                "test-cluster"));
        return cache;
    }

    /// A topic with `partitions` partitions, each replicated `replicas` times.
    protected static TopicMetadata topic(String name, int partitions, int replicas) {
        var partitionList = new ArrayList<PartitionMetadata>();
        for (int i = 0; i < partitions; i++) {
            partitionList.add(PartitionMetadata.of(
                    i, 1, Collections.nCopies(replicas, 1), List.of(1), List.of()));
        }
        return TopicMetadata.of(name, partitionList);
    }

}
