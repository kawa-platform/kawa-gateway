package io.jonasg.kawa.server;

import io.jonasg.kawa.config.AdvertisedListener;
import io.jonasg.kawa.config.BootstrapConfig;
import io.jonasg.kawa.config.BrokerSecurity;
import io.jonasg.kawa.config.ClusterConfig;
import io.jonasg.kawa.config.ListenerConfig;
import io.jonasg.kawa.config.ModuleConfig;
import io.jonasg.kawa.config.ModuleId;
import io.jonasg.kawa.core.Gateway;
import io.jonasg.kawa.http.authentication.AuthenticationProviderRegistry;
import io.jonasg.kawa.http.health.HealthServer;
import io.jonasg.kawa.server.plugin.PluginLoader;
import io.jonasg.kawa.core.InterceptorPipeline;
import io.jonasg.kawa.core.cluster.MetadataCache;
import io.jonasg.kawa.core.metrics.GatewayMetrics;
import io.jonasg.kawa.dataflows.FlowCapture;
import io.jonasg.kawa.dataflows.FlowFlusher;
import io.jonasg.kawa.dataflows.FlowGraphStore;
import io.jonasg.kawa.dataflows.FlowInterceptor;
import io.jonasg.kawa.dataflows.TickingClock;
import io.jonasg.kawa.protocol.kafka.ApiVersionsResponseBuilder;
import io.jonasg.kawa.protocol.kafka.KafkaApiRegistry;
import io.jonasg.kawa.protocol.kafka.KafkaBodyCodec;
import io.jonasg.kawa.protocol.kafka.SupportedVersions;
import io.jonasg.kawa.governance.GovernanceInterceptor;
import io.jonasg.kawa.governance.TopicDescriber;
import io.jonasg.kawa.broker.KafkaBrokerAdmin;
import io.jonasg.kawa.rbac.AuthorizationInterceptor;
import io.jonasg.kawa.server.broker.BrokerConnectionSettings;
import io.jonasg.kawa.server.broker.ClusterConnections;
import io.jonasg.kawa.server.endpoint.BrokerEndpointInterceptor;
import io.jonasg.kawa.server.netty.KafkaListener;
import io.jonasg.kawa.server.netty.ListenerTls;
import io.jonasg.kawa.virtualtopic.FetchSessionRegistry;
import io.jonasg.kawa.virtualtopic.VirtualTopicInterceptor;
import io.jonasg.kawa.virtualtopic.filter.CachingAvroSchemaResolver;
import io.jonasg.kawa.virtualtopic.filter.CachingAvroSubjectResolver;
import io.jonasg.kawa.virtualtopic.filter.SchemaRegistries;
import io.jonasg.kawa.virtualtopic.filter.SchemaRegistryAvroSchemaResolver;
import io.jonasg.kawa.http.metrics.MetricsRoutes;
import io.jonasg.kawa.http.metrics.MetricsServer;
import io.micrometer.core.instrument.binder.jvm.ClassLoaderMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.core.instrument.binder.system.FileDescriptorMetrics;
import io.micrometer.core.instrument.binder.system.ProcessorMetrics;
import io.micrometer.core.instrument.binder.system.UptimeMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/// Netty-based Kafka gateway: accepts client connections, rewrites virtual topics and
/// forwards traffic to the physical cluster.
///
/// The constructor takes the static [BootstrapConfig]: cluster bootstrap servers, broker
/// credentials, config topic name, listeners, advertised endpoint and admin. Virtual topics,
/// RBAC and client auth are `DynamicConfig`: they are read from the config topic and keep updating
/// live via [DynamicConfigManager]; clusters, listeners, admin and advertised stay startup-only.
/// An empty config topic on first boot is valid - the gateway boots with no virtual topics,
/// default-deny RBAC and no client auth.
///
/// The composition root: [start] wires the four bounded components ([DynamicGatewayState],
/// [KafkaListener], [ClusterConnections], [AdminSurface]) together in the required order.
public final class KafkaGateway implements Gateway {

    private static final Logger log = LoggerFactory.getLogger(KafkaGateway.class);

    private final BootstrapConfig config;
    private final MetadataCache cache = new MetadataCache();

    private GatewayMetrics metrics;
    private @Nullable TickingClock clock;
    private FlowCapture flowCapture;
    private FlowGraphStore flowGraph;
    private @Nullable FlowsTopicReader flowsTopicReader;
    private @Nullable FlowsTopicFlusher flowsTopicFlusher;
    private KafkaBodyCodec codec;
    private ApiVersionsResponseBuilder apiVersionsBuilder;
    private DynamicGatewayState dynamicState;
    private final List<KafkaListener> listeners = new ArrayList<>();
    private ClusterConnections connections;
    private @Nullable PrometheusMeterRegistry prometheus;
    private @Nullable JvmGcMetrics gcMetrics;
    private @Nullable HealthServer health;
    private @Nullable MetricsServer metricsServer;
    private @Nullable AdminSurface admin;
    private KafkaBrokerAdmin topicDescriber;
    private @Nullable HttpClient schemaRegistryClient;

    private final AuthenticationProviderRegistry authenticationProviders;

    private volatile boolean running;

    /// A gateway with the authentication providers of the plugins on the classpath.
    public KafkaGateway(BootstrapConfig config) {
        this(config, new PluginLoader(KafkaGateway.class.getClassLoader()).loadAll().authenticationProviders());
    }

    public KafkaGateway(BootstrapConfig config, AuthenticationProviderRegistry authenticationProviders) {
        this.config = config;
        this.authenticationProviders = authenticationProviders;
    }

    @Override
    public void start() throws Exception {
        if (running) {
            log.warn("Cannot start Gateway because it is already running");
            return;
        }
        if (config.admin().enabled()) {
            // fail on an unknown admin.auth.type before connecting to anything
            authenticationProviders.require(config.admin().auth().type());
        }
        try {
            startComponents();
        } catch (Exception | Error e) {
            // a partially started gateway would otherwise keep the JVM alive with its Kafka threads
            closeComponents();
            throw e;
        }
    }

    private void startComponents() throws Exception {

        // Validate cluster, parse bootstrap
        var clusterCfg = config.defaultCluster();
        if (clusterCfg == null || clusterCfg.bootstrapServers().isEmpty()) {
            throw new IllegalStateException("No cluster configured");
        }
        // The Kafka clients (config-topic consumer and writer, admin) take the whole list and fail over themselves.
        String bootstrapServers = String.join(",", clusterCfg.bootstrapServers());
        List<InetSocketAddress> bootstrap = clusterCfg.bootstrapServers().stream().map(KafkaGateway::parseBootstrap).toList();

        // How to reach the brokers (TLS and SASL), for the gateway's Netty connections and for its
        // own Kafka clients. Loads the TLS stores now, so a bad one fails before anything connects.
        var brokerAuth = config.auth().brokerAuth();
        var brokerConnections = BrokerConnectionSettings.of(clusterCfg, brokerAuth);
        var brokerSecurity = BrokerSecurity.clientProperties(clusterCfg.tls(), brokerAuth);
        log.info("connecting to the cluster over {}", BrokerSecurity.protocol(clusterCfg.tls(), brokerAuth));

        // How clients reach the gateway. Loads the listener's TLS stores now, for the same reason.
        var listenerTlsByConfig = new ArrayList<@Nullable ListenerTls>();
        for (var listenerConfig : config.listeners()) {
            listenerTlsByConfig.add(listenerConfig.tls() == null ? null : ListenerTls.from(listenerConfig.tls()));
        }

        // Schema registries for Avro record values in consume filters and transformations. Set up now, so an
        // unsupported registry config fails before anything connects.
        SchemaRegistries schemaRegistries = schemaRegistries(clusterCfg);

        // Shared infrastructure
        metrics = new GatewayMetrics(config.metrics().enabled() ? prometheusRegistry() : new SimpleMeterRegistry());
        clock = new TickingClock();
        flowCapture = new FlowCapture(clock, metrics.registry(),
                () -> dynamicState.configManager().getActiveConfigOrEmpty().dataFlows().retentionDuration());
        var kawaApiRegistry = KafkaApiRegistry.create();
        codec = new KafkaBodyCodec(kawaApiRegistry);
        apiVersionsBuilder = new ApiVersionsResponseBuilder(SupportedVersions.from(kawaApiRegistry));

        // Dynamic config holders, filled from the config topic below
        dynamicState = new DynamicGatewayState(bootstrapServers, config.configTopic(), brokerSecurity, schemaRegistries);

        // Bind the client listener; resolve the advertised endpoint. The listener closes every
        // connection until the dispatcher is installed below.
        var advertisedByListener = new LinkedHashMap<String, AdvertisedListener>();
        AdvertisedListener defaultAdvertised = null;
        for (int i = 0; i < config.listeners().size(); i++) {
            var listenerConfig = config.listeners().get(i);
            var advertised = bindListener(listenerConfig, listenerTlsByConfig.get(i));
            if (listenerConfig.name() != null) {
                advertisedByListener.put(listenerConfig.name(), advertised);
            }
            if (defaultAdvertised == null) {
                defaultAdvertised = advertised;
            }
        }
        var listener = listeners.getFirst();

        // Health probes on the admin address, bound before the blocking config load below so that
        // /health/ready answers 503 while the gateway starts. The admin server takes this port over when enabled.
        var healthProbe = new GatewayHealth(listener, dynamicState, cache);
        var healthServer = new HealthServer(config.admin().host(), config.admin().port(), healthProbe);
        // /metrics goes on the admin port unless metrics.port names a port of its own
        var metricsConfig = config.metrics();
        boolean ownMetricsPort = metricsConfig.port() != null && !metricsConfig.port().equals(config.admin().port());
        if (prometheus != null && !ownMetricsPort) {
            MetricsRoutes.register(healthServer.router(), prometheus::scrape);
        }
        healthServer.start();
        health = healthServer;
        if (prometheus != null && ownMetricsPort) {
            var host = metricsConfig.host() != null ? metricsConfig.host() : config.admin().host();
            metricsServer = new MetricsServer(host, metricsConfig.port(), prometheus::scrape);
            metricsServer.start();
        }

        // Interceptor pipeline, built before the config load so every applied snapshot switches its modules
        topicDescriber = new KafkaBrokerAdmin(bootstrapServers, brokerSecurity);
        RequestPipeline requestPipeline = buildPipeline(dynamicState, advertisedByListener, defaultAdvertised, topicDescriber);

        // Dynamic config from the config topic (blocks until caught up)
        var flowsTopicProvisioner = new FlowsTopicProvisioner(topicDescriber, config.flowsTopic());
        flowGraph = new FlowGraphStore(Clock.systemUTC(),
                () -> dynamicState.configManager().getActiveConfigOrEmpty().dataFlows().retentionDuration());
        var topicReader = new FlowsTopicReader(bootstrapServers, config.flowsTopic(), brokerSecurity, flowGraph);
        flowsTopicReader = topicReader;
        var topicFlusher = new FlowsTopicFlusher(bootstrapServers, config.flowsTopic(), brokerSecurity, flowCapture,
                new FlowFlusher(flowGraph, metrics.registry()));
        flowsTopicFlusher = topicFlusher;
        dynamicState.start(requestPipeline.pipeline(), applied -> {
            flowsTopicProvisioner.apply(applied);
            topicReader.apply(applied);
            topicFlusher.apply(applied);
        });
        warnWhenRbacHasNoAcls(dynamicState);

        // Broker connections (metadata client) - the same static bootstrap that hosts the
        //    config topic. The dynamic snapshot's `clusters` map is carried in the message but
        //    not used for routing in this milestone.
        connections = new ClusterConnections(codec, requestPipeline.pipeline(), metrics, cache,
                bootstrap, brokerConnections);
        connections.start();

        // Dispatcher - installed only after the initial metadata fetch, so the listener
        //    (bound earlier for advertised-port resolution) closes every connection until the
        //    gateway can actually route.
        var dispatcher = new KafkaClientRequestHandler(
                codec, apiVersionsBuilder, requestPipeline.pipeline(),
                connections.router(), connections.pool(), connections.metadataClient(),
                metrics, requestPipeline.fetchSessions(), dynamicState.saslAuthenticator());
        listeners.forEach(bound -> bound.installDispatcher(dispatcher));

        //  Admin surface, which serves the same health routes on the port the health server holds
        if (config.admin().enabled()) {
            healthServer.stop();
            admin = new AdminSurface(config.admin(), dynamicState, cache, connections.metadataClient(), bootstrapServers,
                    brokerSecurity, authenticationProviders, healthProbe,
                    new GatewayCluster(Objects.requireNonNull(config.defaultClusterName()), cache), schemaRegistries,
                    flowGraph);
            if (prometheus != null && !ownMetricsPort) {
                MetricsRoutes.register(admin.router(), prometheus::scrape);
            }
            admin.start();
        }
        running = true;
    }

    @Override
    public void stop() {
        if (!running) {
            return;
        }
        running = false;
        closeComponents();
    }

    private void closeComponents() {
        if (health != null) {
            health.close();
        }
        if (metricsServer != null) {
            metricsServer.close();
            metricsServer = null;
        }
        if (admin != null) {
            admin.close();
        }
        if (dynamicState != null) {
            dynamicState.close();
        }
        // before the reader, which empties the graph the flusher compares against
        if (flowsTopicFlusher != null) {
            flowsTopicFlusher.close();
        }
        if (flowsTopicReader != null) {
            flowsTopicReader.close();
        }
        if (connections != null) {
            connections.close();
        }
        listeners.forEach(KafkaListener::close);
        listeners.clear();
        if (topicDescriber != null) {
            topicDescriber.close();
        }
        if (schemaRegistryClient != null) {
            schemaRegistryClient.close();
        }
        if (gcMetrics != null) {
            gcMetrics.close();
            gcMetrics = null;
        }
        if (prometheus != null) {
            prometheus.close();
            prometheus = null;
        }
        if (clock != null) {
            clock.close();
        }
    }

    /// The Prometheus registry behind `/metrics`, with the JVM and process meters bound.
    private PrometheusMeterRegistry prometheusRegistry() {
        var registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        new JvmMemoryMetrics().bindTo(registry);
        new JvmThreadMetrics().bindTo(registry);
        new ClassLoaderMetrics().bindTo(registry);
        new ProcessorMetrics().bindTo(registry);
        new FileDescriptorMetrics().bindTo(registry);
        new UptimeMetrics().bindTo(registry);
        gcMetrics = new JvmGcMetrics();
        gcMetrics.bindTo(registry);
        prometheus = registry;
        return registry;
    }

    public int boundPort() {
        return listeners.getFirst().boundPort();
    }

    /// The flow capture of the data flows module. Only after [#start].
    public FlowCapture flowCapture() {
        return flowCapture;
    }

    /// The flow graph read from the flows topic, empty while the data flows module is off. Only after [#start].
    public FlowGraphStore flowGraph() {
        return flowGraph;
    }

    /// The bound port of the admin HTTP server, or `-1` when the admin surface is disabled.
    public int adminBoundPort() {
        return admin == null ? -1 : admin.boundPort();
    }

    /// The schema registry of each physical topic's cluster. The gateway forwards to a single
    /// cluster, so every physical topic lives on it and uses its registry, caching each schema id
    /// (to decode with) and subject (to encode transformed values with).
    private SchemaRegistries schemaRegistries(ClusterConfig clusterCfg) {
        var registry = clusterCfg.schemaRegistry();
        if (registry == null) {
            return SchemaRegistries.NONE;
        }
        if (registry.tls() != null) {
            throw new IllegalStateException("schemaRegistry.tls is not supported yet; remove it to trust the JVM's default CAs");
        }
        schemaRegistryClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .build();
        log.info("decoding and encoding Avro record values with the schema registry at {}", registry.url());
        var resolver = new SchemaRegistryAvroSchemaResolver(registry.url(), registry.basicAuth(), schemaRegistryClient);
        return SchemaRegistries.of(new CachingAvroSchemaResolver(resolver), new CachingAvroSubjectResolver(resolver));
    }

    private RequestPipeline buildPipeline(
            DynamicGatewayState state,
            Map<String, AdvertisedListener> advertisedByListener,
            AdvertisedListener defaultAdvertised,
            TopicDescriber topics
    ) {
        var fetchSessions = new FetchSessionRegistry();
        var governance = state.governance();
        var pipeline = InterceptorPipeline.builder()
                .module(ModuleId.RBAC, new AuthorizationInterceptor(state.authorizer(), state.virtualTopics()))
                .module(ModuleId.GOVERNANCE, new GovernanceInterceptor(() -> governance, topics, state.virtualTopics()::toPhysical))
                .module(ModuleId.DATA_FLOWS, new FlowInterceptor(flowCapture, state.virtualTopics(), fetchSessions))
                .module(ModuleId.VIRTUAL_TOPICS, new VirtualTopicInterceptor(state.virtualTopics(), fetchSessions, cache,
                        // the connections are started after the pipeline is built, but before it sees a request
                        () -> connections.metadataClient().refresh()))
                .always(new BrokerEndpointInterceptor(advertisedByListener, defaultAdvertised))
                .build();
        return new RequestPipeline(pipeline, fetchSessions);
    }

    /// RBAC is default-deny: switched on without roles or groups, every Kafka request is denied.
    private static void warnWhenRbacHasNoAcls(DynamicGatewayState state) {
        var modules = state.configManager().getActiveConfigOrEmpty().modules();
        if (ModuleConfig.stateOf(ModuleId.RBAC, modules).enabled() && !state.authorizer().hasAnyAcls()) {
            log.warn("RBAC has no roles or groups configured - every request will be denied");
        }
    }

    private record RequestPipeline(InterceptorPipeline pipeline, FetchSessionRegistry fetchSessions) {
    }

    /// Binds one client listener, registers it in `listeners` and returns the endpoint it advertises to clients.
    private AdvertisedListener bindListener(ListenerConfig listenerConfig, @Nullable ListenerTls tls) throws InterruptedException {
        var listener = new KafkaListener(metrics, codec, listenerConfig.securityProtocol(), tls, listenerConfig.name());
        listeners.add(listener);
        int boundPort = listener.bind(listenerConfig.host(), listenerConfig.port());
        var advertised = resolveAdvertised(listenerConfig.advertised(), boundPort);
        log.info("kawa gateway listening on {}:{} over {} (advertised as {}:{}){}",
                listenerConfig.host(), boundPort, listenerConfig.securityProtocol(), advertised.host(), advertised.port(),
                listenerConfig.name() == null ? "" : " as listener " + listenerConfig.name());
        return advertised;
    }

    /// The advertised endpoint of a listener: unset parts stay unset, and port 0 or none is the bound port.
    private static AdvertisedListener resolveAdvertised(@Nullable AdvertisedListener configured, int boundPort) {
        var advertised = configured == null ? new AdvertisedListener(null, null, null) : configured;
        Integer port = advertised.port() == null || advertised.port() == 0 ? boundPort : advertised.port();
        return AdvertisedListener.of(advertised.nodeId(), advertised.host(), port);
    }

    private static InetSocketAddress parseBootstrap(String server) {
        int scheme = server.indexOf("://");
        String hostPort = scheme >= 0 ? server.substring(scheme + 3) : server;
        int colon = hostPort.lastIndexOf(':');
        if (colon < 0) {
            throw new IllegalArgumentException("Invalid bootstrap server: " + server);
        }
        String host = hostPort.substring(0, colon);
        int port = Integer.parseInt(hostPort.substring(colon + 1));
        return new InetSocketAddress(host, port);
    }
}
