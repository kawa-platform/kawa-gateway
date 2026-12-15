package io.jonasg.kawa.it;

import org.junit.jupiter.api.Test;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;

/// A gateway with the admin API enabled and `metrics.enabled: false`.
class MetricsSwitchedOffWithAdminIT extends MetricsTestSupport {

    @Override
    protected boolean adminEnabled() {
        return true;
    }

    @Override
    protected boolean metricsEnabled() {
        return false;
    }

    @Test
    void answersNotFoundForAScrape() throws Exception {
        // given - a ready gateway with metrics switched off
        awaitReady();

        // when
        var response = get("/metrics");

        // then
        assertThat(response).hasStatusCode(404);
    }
}
