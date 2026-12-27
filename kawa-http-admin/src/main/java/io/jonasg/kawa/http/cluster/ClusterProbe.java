package io.jonasg.kawa.http.cluster;

import java.time.Duration;
import java.util.Optional;

/// The upstream cluster `GET /cluster` reports on. Read on every request, so the answer follows the
/// live state.
public interface ClusterProbe {

    /// The name of the cluster in the bootstrap config.
    String name();

    /// Kafka's own id of the cluster, or empty if unknown.
    Optional<String> clusterId();

    /// Time since the cluster view was last refreshed from the brokers, or empty if it never was.
    Optional<Duration> timeSinceRefresh();
}
