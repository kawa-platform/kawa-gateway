package io.jonasg.kawa.http.cluster;

import io.jonasg.kawa.http.AdminHttpSliceTestBase;
import org.junit.jupiter.api.Test;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Optional;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;
import static net.javacrumbs.jsonunit.assertj.JsonAssertions.assertThatJson;

class GetClusterSliceTest extends AdminHttpSliceTestBase {

    private final FakeClusterProbe probe = new FakeClusterProbe();

    @Test
    void reportsTheConnectedCluster() throws Exception {
        // given
        startClusterServer();

        // when
        var clusterResp = send("GET", "/cluster");

        // then
        assertThat(clusterResp).hasStatusCode(200);
        assertThatJson(clusterResp.body()).isEqualTo("""
                {"name": "default", "clusterId": "MkU3OEVBNTcwNTJENDM2Qk", "connected": true}
                """);
    }

    @Test
    void staysConnectedWhenTheLastRefreshIsExactlyThirtySecondsOld() throws Exception {
        // given
        probe.timeSinceRefresh = Optional.of(Duration.ofSeconds(30));
        startClusterServer();

        // when
        var clusterResp = send("GET", "/cluster");

        // then
        assertThat(clusterResp).hasStatusCode(200);
        assertThatJson(clusterResp.body()).node("connected").isEqualTo(true);
    }

    @Test
    void reportsTheLastKnownClusterAsDisconnectedWhenTheRefreshIsStale() throws Exception {
        // given
        probe.timeSinceRefresh = Optional.of(Duration.ofSeconds(30).plusMillis(1));
        startClusterServer();

        // when
        var clusterResp = send("GET", "/cluster");

        // then
        assertThat(clusterResp).hasStatusCode(200);
        assertThatJson(clusterResp.body()).isEqualTo("""
                {"name": "default", "clusterId": "MkU3OEVBNTcwNTJENDM2Qk", "connected": false}
                """);
    }

    @Test
    void reportsANullClusterIdAndDisconnectedWhenNeverRefreshed() throws Exception {
        // given
        probe.clusterId = Optional.empty();
        probe.timeSinceRefresh = Optional.empty();
        startClusterServer();

        // when
        var clusterResp = send("GET", "/cluster");

        // then
        assertThat(clusterResp).hasStatusCode(200);
        assertThatJson(clusterResp.body()).isEqualTo("""
                {"name": "default", "clusterId": null, "connected": false}
                """);
    }

    @Test
    void rejectsARequestWithoutAToken() throws Exception {
        // given
        enableOAuth();
        startClusterServer();

        // when
        var clusterResp = send("GET", "/cluster");

        // then
        assertThat(clusterResp).hasStatusCode(401);
    }

    @Test
    void answersARequestWithAValidToken() throws Exception {
        // given
        enableOAuth();
        startClusterServer();
        String token = login("admin@kawa", "s3cret");

        // when
        HttpResponse<String> clusterResp = send("GET", "/cluster", null, bearer(token));

        // then
        assertThat(clusterResp).hasStatusCode(200);
    }

    /// The router only takes routes before the server starts.
    private void startClusterServer() throws InterruptedException {
        startServer(router -> ClusterRoutes.register(router, probe));
    }

    private static final class FakeClusterProbe implements ClusterProbe {

        private Optional<String> clusterId = Optional.of("MkU3OEVBNTcwNTJENDM2Qk");
        private Optional<Duration> timeSinceRefresh = Optional.of(Duration.ZERO);

        @Override
        public String name() {
            return "default";
        }

        @Override
        public Optional<String> clusterId() {
            return clusterId;
        }

        @Override
        public Optional<Duration> timeSinceRefresh() {
            return timeSinceRefresh;
        }
    }
}
