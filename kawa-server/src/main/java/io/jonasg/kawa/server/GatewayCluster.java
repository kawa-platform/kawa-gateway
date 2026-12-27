package io.jonasg.kawa.server;

import io.jonasg.kawa.core.cluster.MetadataCache;
import io.jonasg.kawa.http.cluster.ClusterProbe;

import java.time.Duration;
import java.util.Optional;

/// The configured cluster's name plus what the [MetadataCache] currently knows about it.
record GatewayCluster(String name, MetadataCache cache) implements ClusterProbe {

    @Override
    public Optional<String> clusterId() {
        return cache.clusterId();
    }

    @Override
    public Optional<Duration> timeSinceRefresh() {
        return cache.timeSinceLastRefresh();
    }
}
