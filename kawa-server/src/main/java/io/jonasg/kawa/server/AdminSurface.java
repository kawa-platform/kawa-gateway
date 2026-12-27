package io.jonasg.kawa.server;

import io.jonasg.kawa.dataflows.FlowGraphStore;
import io.jonasg.kawa.config.AdminConfig;
import io.jonasg.kawa.core.cluster.MetadataCache;
import io.jonasg.kawa.core.cluster.MetadataRefresher;
import io.jonasg.kawa.http.AdminHttpServer;
import io.jonasg.kawa.http.AdminServices;
import io.jonasg.kawa.http.authentication.AuthenticationProviderRegistry;
import io.jonasg.kawa.http.cluster.ClusterProbe;
import io.jonasg.kawa.http.cluster.ClusterRoutes;
import io.jonasg.kawa.http.health.HealthProbe;
import io.jonasg.kawa.http.health.HealthRoutes;
import io.jonasg.kawa.http.web.Router;
import io.jonasg.kawa.broker.KafkaBrokerAdmin;
import io.jonasg.kawa.broker.KafkaRecordReader;
import io.jonasg.kawa.mcp.KawaMcpServer;
import io.jonasg.kawa.virtualtopic.filter.SchemaRegistries;

import java.util.Properties;

/// The admin HTTP surface: the [KafkaBrokerAdmin] that creates/deletes physical topics on the
/// broker and the [AdminHttpServer] that exposes the gateway's state and dynamic config to a
/// UI, plus the [KawaMcpServer] served at `/mcp` on the same port. Config writes go through the
/// [DynamicGatewayState]'s config manager to the config topic.
public final class AdminSurface implements AutoCloseable {

    private final AdminServices services;
    private final AdminHttpServer server;
    private final KawaMcpServer mcp;

    public AdminSurface(AdminConfig config, DynamicGatewayState state, MetadataCache cache,
                        MetadataRefresher metadataRefresher, String bootstrapServers, Properties brokerSecurity,
                        AuthenticationProviderRegistry authenticationProviders, HealthProbe health, ClusterProbe cluster,
                        SchemaRegistries schemaRegistries, FlowGraphStore flowGraph) {
        var brokerAdmin = new KafkaBrokerAdmin(bootstrapServers, brokerSecurity);
        services = AdminServices.create(state.virtualTopics(), cache, metadataRefresher,
                DynamicConfigManager.DEFAULT_APPLY_WAIT_TIMEOUT, state.configManager(),
                state.governance(), brokerAdmin, schemaRegistries, flowGraph, config.auth(), config.publicUrl(),
                System::getenv);
        server = new AdminHttpServer(config, services, authenticationProviders);
        HealthRoutes.register(server.router(), health);
        ClusterRoutes.register(server.router(), cluster);
        mcp = new KawaMcpServer(server.router(), services, config.cors(),
                new KafkaRecordReader(bootstrapServers, brokerSecurity), schemaRegistries);
    }

    /// The routes served, for registering more before [#start()].
    public Router router() {
        return server.router();
    }

    public void start() throws InterruptedException {
        server.start();
    }

    public int boundPort() {
        return server.boundPort();
    }

    @Override
    public void close() {
        mcp.close();
        server.stop();
        services.close(); // closes the BrokerAdmin
    }
}
