package io.jonasg.kawa.it;

import org.junit.jupiter.api.Test;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;

/// A gateway with `metrics.enabled: false` and a `metrics.port` set.
class MetricsSwitchedOffWithOwnPortIT extends MetricsTestSupport {

    @Override
    protected boolean adminEnabled() {
        return false;
    }

    @Override
    protected boolean metricsEnabled() {
        return false;
    }

    @Override
    protected boolean ownMetricsPort() {
        return true;
    }

    @Test
    void refusesConnectionsOnTheMetricsPort() throws Exception {
        // given - a ready gateway with metrics switched off
        awaitReady();

        // when
        boolean refused = metricsPortRefusesConnections();

        // then
        assertThat(refused)
                .withFailMessage(() -> "Something listens on the metrics port although metrics are switched off")
                .isTrue();
    }

    @Test
    void keepsHealthOnTheAdminPort() throws Exception {
        // given - a gateway with metrics switched off
        awaitReady();

        // when
        var response = get("/health/ready");

        // then
        assertThat(response).hasStatusCode(200);
    }
}
