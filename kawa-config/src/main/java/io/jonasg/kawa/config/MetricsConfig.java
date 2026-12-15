package io.jonasg.kawa.config;

/// The `metrics` section of the bootstrap file.
///
/// @param enabled whether `/metrics` serves the Prometheus scrape (defaults to `true`)
public record MetricsConfig(Boolean enabled) {

    public MetricsConfig {
        if (enabled == null) {
            enabled = true;
        }
    }
}
