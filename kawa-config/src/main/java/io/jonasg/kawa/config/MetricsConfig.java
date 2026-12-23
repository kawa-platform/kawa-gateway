package io.jonasg.kawa.config;

import org.jspecify.annotations.Nullable;

/// The `metrics` section of the bootstrap file.
///
/// @param enabled whether `/metrics` serves the Prometheus scrape (defaults to `true`)
/// @param port    a port of its own for `/metrics`, or `null` to serve it on the admin port. A port equal to
///                `admin.port` also means the admin port
/// @param host    the address the separate metrics port binds to (defaults to `admin.host`); only valid
///                together with a `port` that differs from `admin.port`
public record MetricsConfig(Boolean enabled, @Nullable Integer port, @Nullable String host) {

    public MetricsConfig {
        if (enabled == null) {
            enabled = true;
        }
    }

    /// No metrics section: enabled, on the admin port.
    public MetricsConfig() {
        this(null, null, null);
    }
}
