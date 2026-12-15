package io.jonasg.kawa.it;

/// The Prometheus scrape of a gateway with the admin API disabled: the health-only server on the admin address
/// serves it.
class MetricsWithoutAdminIT extends MetricsEnabledTestSupport {

    @Override
    protected boolean adminEnabled() {
        return false;
    }
}
