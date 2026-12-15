package io.jonasg.kawa.it;

import org.junit.jupiter.api.Test;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;

/// The Prometheus scrape of a gateway with the admin API enabled and its default `oauth` authentication.
class MetricsWithAdminIT extends MetricsEnabledTestSupport {

    @Override
    protected boolean adminEnabled() {
        return true;
    }

    @Test
    void stillRefusesTheAdminApiWithoutCredentials() throws Exception {
        // given - a gateway whose scrape endpoint is open
        awaitReady();

        // when
        var response = get("/topics");

        // then
        assertThat(response).hasStatusCode(401);
    }
}
