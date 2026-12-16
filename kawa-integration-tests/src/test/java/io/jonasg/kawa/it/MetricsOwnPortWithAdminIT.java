package io.jonasg.kawa.it;

import org.junit.jupiter.api.Test;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;

/// The Prometheus scrape on its own `metrics.port`, with the admin API enabled on a different port.
class MetricsOwnPortWithAdminIT extends MetricsEnabledTestSupport {

    @Override
    protected boolean adminEnabled() {
        return true;
    }

    @Override
    protected boolean ownMetricsPort() {
        return true;
    }

    @Test
    void answersNotFoundForAScrapeOnTheAdminPort() throws Exception {
        // given - a ready gateway that serves its scrape on a port of its own
        awaitReady();

        // when
        var response = get("/metrics");

        // then
        assertThat(response).hasStatusCode(404);
    }
}
