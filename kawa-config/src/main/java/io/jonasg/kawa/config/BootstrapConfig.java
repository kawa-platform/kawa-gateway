package io.jonasg.kawa.config;

import org.jspecify.annotations.Nullable;

import java.util.HashSet;
import java.util.List;
import java.util.Map;

/// The static bootstrap configuration, loaded once at startup from the `--config` YAML file by
/// [BootstrapConfigLoader]. Everything that changes at runtime (client auth, RBAC, virtual topics,
/// governance, admin users, modules) is [DynamicConfig] and lives in the config topic instead.
///
/// @param listeners   client-facing listeners
/// @param clusters    upstream Kafka clusters
/// @param advertised  the legacy top-level endpoint advertised to clients in rewritten metadata. With a single
///                    listener that sets no `advertised` of its own, it is that listener's endpoint
/// @param auth        how the gateway authenticates to the brokers
/// @param admin       admin HTTP listener configuration
/// @param configTopic the topic that holds the dynamic gateway config (defaults to `__kawa`)
/// @param metrics     the Prometheus `/metrics` endpoint (on by default)
/// @param flowsTopic  the topic of the data flows module (defaults to `__kawa_flows`)
public record BootstrapConfig(
        List<ListenerConfig> listeners,
        Map<String, ClusterConfig> clusters,
        AdvertisedListener advertised,
        Auth auth,
        AdminConfig admin,
        String configTopic,
        MetricsConfig metrics,
        String flowsTopic) {

    public BootstrapConfig(
            List<ListenerConfig> listeners,
            Map<String, ClusterConfig> clusters,
            AdvertisedListener advertised,
            Auth auth,
            AdminConfig admin,
            String configTopic,
            MetricsConfig metrics) {
        this(listeners, clusters, advertised, auth, admin, configTopic, metrics, null);
    }

    public BootstrapConfig {
        if (metrics == null) {
            metrics = new MetricsConfig();
        }
        if (listeners == null) {
            listeners = List.of(new ListenerConfig(null, 9092));
        }
        if (clusters == null) {
            clusters = Map.of();
        }
        if (auth == null) {
            auth = new Auth(null);
        }
        if (admin == null) {
            admin = new AdminConfig(false, null, null, null);
        }
        if (configTopic == null) {
            configTopic = "__kawa";
        }
        if (metrics.host() != null && (metrics.port() == null || metrics.port().equals(admin.port()))) {
            throw new IllegalArgumentException(
                    "metrics.host needs a metrics.port that differs from admin.port");
        }
        if (flowsTopic == null) {
            flowsTopic = "__kawa_flows";
        }
        validateNames(listeners);
        if (listeners.size() == 1 && advertised != null && listeners.getFirst().advertised() == null) {
            listeners = List.of(listeners.getFirst().withAdvertised(advertised));
        }
        if (advertised == null) {
            ListenerConfig first = listeners.getFirst();
            advertised = new AdvertisedListener(null, null, first.port());
        }
    }

    public BootstrapConfig(
            List<ListenerConfig> listeners,
            Map<String, ClusterConfig> clusters,
            AdvertisedListener advertised,
            Auth auth,
            AdminConfig admin,
            String configTopic) {
        this(listeners, clusters, advertised, auth, admin, configTopic, null, null);
    }

    private static void validateNames(List<ListenerConfig> listeners) {
        var seen = new HashSet<String>();
        for (ListenerConfig listener : listeners) {
            if (listener.name() == null) {
                if (listeners.size() > 1) {
                    throw new IllegalArgumentException(
                            "listener " + listener.host() + ":" + listener.port() + " needs a name: names are required "
                                    + "when more than one listener is configured");
                }
            } else if (!seen.add(listener.name())) {
                throw new IllegalArgumentException("duplicate listener name '" + listener.name() + "'");
            }
        }
    }

    /// The default cluster (first entry), or `null` if none is configured.
    public @Nullable ClusterConfig defaultCluster() {
        if (clusters.isEmpty()) {
            return null;
        }
        return clusters.values().iterator().next();
    }

    /// The name of the default cluster (first entry), or `null` if none is configured.
    public @Nullable String defaultClusterName() {
        if (clusters.isEmpty()) {
            return null;
        }
        return clusters.keySet().iterator().next();
    }

    /// The `auth` section of the bootstrap file.
    ///
    /// @param brokerAuth SASL credentials the gateway uses towards the brokers, or `null` when the
    ///                   brokers do not require SASL
    public record Auth(@Nullable BrokerAuthConfig brokerAuth) {
    }
}
