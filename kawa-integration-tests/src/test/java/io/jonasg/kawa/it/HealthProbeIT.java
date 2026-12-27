package io.jonasg.kawa.it;

import org.junit.jupiter.api.Test;

import java.net.http.HttpResponse;

import static net.javacrumbs.jsonunit.assertj.JsonAssertions.assertThatJson;
import static org.assertj.core.api.Assertions.assertThat;

/// The health probes and cluster status of a gateway with the admin HTTP server enabled, served on the admin port.
class HealthProbeIT extends AdminHTTPTestSupport {

    @Test
    void answersLiveAndReadyOnTheAdminPort() throws Exception {
        // given - a gateway that has loaded its config and refreshed its cluster view

        // when - the readiness probe is asked
        eventually(() -> {
            HttpResponse<String> ready = httpExec(reqBuilder("/health/ready").GET().build());

            // then
            assertThat(ready.statusCode()).isEqualTo(200);
        });

        // and - the liveness probe is asked
        HttpResponse<String> live = httpExec(reqBuilder("/health/live").GET().build());

        // then
        assertThat(live.statusCode()).isEqualTo(200);
    }

    @Test
    void reportsTheConnectedKafkaClusterOnTheAdminPort() throws Exception {
        // given - the cluster id the broker itself reports
        String clusterId = brokerAdmin.describeCluster().clusterId().get();

        // when - the gateway is asked about its cluster
        eventually(() -> {
            HttpResponse<String> cluster = httpExec(reqBuilder("/cluster").GET().build());

            // then
            assertThat(cluster.statusCode())
                    .withFailMessage(() -> "GET /cluster did not answer 200: " + cluster.statusCode() + " " + cluster.body())
                    .isEqualTo(200);
            assertThatJson(cluster.body()).isEqualTo("""
                    {"name": "default", "clusterId": "%s", "connected": true}
                    """.formatted(clusterId));
        });
    }
}
