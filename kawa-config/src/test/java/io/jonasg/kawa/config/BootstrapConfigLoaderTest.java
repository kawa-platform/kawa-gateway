package io.jonasg.kawa.config;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BootstrapConfigLoaderTest {

    private final BootstrapConfigLoader loader = new BootstrapConfigLoader();

    @Test
    void loadsFullConfiguration() {
        // when
        BootstrapConfig config = loader.loadFromYaml("""
                listeners:
                  - host: 0.0.0.0
                    port: 9092
                clusters:
                  default:
                    bootstrapServers:
                      - localhost:9093
                      - localhost:9094
                advertised:
                  nodeId: 7
                  host: gw.example.com
                  port: 9092
                """);

        // then
        assertThat(config.listeners()).hasSize(1);
        assertThat(config.listeners().getFirst().host()).isEqualTo("0.0.0.0");
        assertThat(config.listeners().getFirst().port()).isEqualTo(9092);
        assertThat(config.listeners().getFirst().advertised())
                .isEqualTo(new AdvertisedListener(7, "gw.example.com", 9092));
        assertThat(config.defaultCluster().bootstrapServers()).containsExactly("localhost:9093", "localhost:9094");
        assertThat(config.advertised()).isEqualTo(new AdvertisedListener(7, "gw.example.com", 9092));
    }

    @Test
    void appliesDefaults() {
        // when
        BootstrapConfig config = loader.loadFromYaml("listeners:\n  - port: 9092\n");

        // then
        assertThat(config.listeners()).containsExactly(new ListenerConfig("0.0.0.0", 9092));
        assertThat(config.clusters()).isEmpty();
        assertThat(config.advertised()).isEqualTo(new AdvertisedListener(1, "localhost", 9092));
        assertThat(config.auth().brokerAuth()).isNull();
        assertThat(config.admin().enabled()).isFalse();
        assertThat(config.configTopic()).isEqualTo("__kawa");
    }

    @Test
    void loadsConfigTopic() {
        // when
        BootstrapConfig config = loader.loadFromYaml("""
                configTopic: kawa-config
                listeners:
                  - port: 9092
                """);

        // then
        assertThat(config.configTopic()).isEqualTo("kawa-config");
    }

    @Test
    void enablesMetricsByDefault() {
        // when
        BootstrapConfig config = loader.loadFromYaml("listeners:\n  - port: 9092\n");

        // then
        assertThat(config.metrics().enabled())
                .withFailMessage(() -> "Metrics were not enabled although the config has no 'metrics' section")
                .isTrue();
    }

    @Test
    void loadsMetricsSwitchedOff() {
        // when
        BootstrapConfig config = loader.loadFromYaml("""
                metrics:
                  enabled: false
                listeners:
                  - port: 9092
                """);

        // then
        assertThat(config.metrics().enabled())
                .withFailMessage(() -> "'metrics.enabled: false' was not loaded")
                .isFalse();
    }

    @Test
    void leavesMetricsPortAndHostUnsetByDefault() {
        // when
        BootstrapConfig config = loader.loadFromYaml("listeners:\n  - port: 9092\n");

        // then
        assertThat(config.metrics().port())
                .withFailMessage(() -> "'metrics.port' was set although the config has no 'metrics' section")
                .isNull();
        assertThat(config.metrics().host())
                .withFailMessage(() -> "'metrics.host' was set although the config has no 'metrics' section")
                .isNull();
    }

    @Test
    void loadsMetricsPortAndHost() {
        // when
        BootstrapConfig config = loader.loadFromYaml("""
                admin:
                  port: 8081
                metrics:
                  port: 9404
                  host: 127.0.0.1
                listeners:
                  - port: 9092
                """);

        // then
        assertThat(config.metrics().port())
                .withFailMessage(() -> "'metrics.port: 9404' was not loaded")
                .isEqualTo(9404);
        assertThat(config.metrics().host())
                .withFailMessage(() -> "'metrics.host: 127.0.0.1' was not loaded")
                .isEqualTo("127.0.0.1");
    }

    @Test
    void rejectsMetricsHostWithoutMetricsPort() {
        assertThatThrownBy(() -> loader.loadFromYaml("""
                metrics:
                  host: 127.0.0.1
                listeners:
                  - port: 9092
                """))
                .withFailMessage(() -> "'metrics.host' without 'metrics.port' was not rejected")
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsMetricsHostWhenMetricsPortEqualsAdminPort() {
        assertThatThrownBy(() -> loader.loadFromYaml("""
                admin:
                  port: 8081
                metrics:
                  port: 8081
                  host: 127.0.0.1
                listeners:
                  - port: 9092
                """))
                .withFailMessage(() -> "'metrics.host' with 'metrics.port' equal to 'admin.port' was not rejected")
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void defaultsFlowsTopicToKawaFlows() {
        // when
        BootstrapConfig config = loader.loadFromYaml("listeners:\n  - port: 9092\n");

        // then
        assertThat(config.flowsTopic())
                .withFailMessage(() -> "flowsTopic did not default to __kawa_flows: " + config.flowsTopic())
                .isEqualTo("__kawa_flows");
    }

    @Test
    void loadsFlowsTopic() {
        // when
        BootstrapConfig config = loader.loadFromYaml("""
                flowsTopic: kawa-flows
                listeners:
                  - port: 9092
                """);

        // then
        assertThat(config.flowsTopic())
                .withFailMessage(() -> "flowsTopic was not loaded: " + config.flowsTopic())
                .isEqualTo("kawa-flows");
    }

    @Test
    void rejectsUnknownKeys() {
        assertThatThrownBy(() -> loader.loadFromYaml("""
                listener:
                  - port: 9092
                """))
                .withFailMessage(() -> "The misspelled 'listener' key was not rejected")
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("listener");
    }

    @Test
    void rejectsUnknownNestedKeys() {
        assertThatThrownBy(() -> loader.loadFromYaml("""
                admin:
                  enabled: true
                  prot: 8081
                """))
                .withFailMessage(() -> "The misspelled 'admin.prot' key was not rejected")
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("prot");
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "virtualTopics:\n  orders: orders-v2\n",
        "rbac:\n  roles: {}\n",
        "governance:\n  rules: {}\n",
        "adminUsers: {}\n",
        "modules: {}\n",
        "oauthClients: {}\n",
        "auth:\n  mechanisms: [PLAIN]\n",
        "auth:\n  clients:\n    alice:\n      mechanism: PLAIN\n      password: s3cret\n",
    })
    void rejectsDynamicSections(String yaml) {
        assertThatThrownBy(() -> loader.loadFromYaml(yaml))
                .withFailMessage(() -> "The dynamic section was accepted in the bootstrap file:\n" + yaml)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unrecognized property");
    }

    @Test
    void loadsBrokerAuthConfiguration() {
        // when
        BootstrapConfig config = loader.loadFromYaml("""
                auth:
                  brokerAuth:
                    mechanism: PLAIN
                    username: gateway-service
                    password: s3cret
                listeners:
                  - port: 9092
                """);

        // then
        assertThat(config.auth().brokerAuth()).isNotNull();
        assertThat(config.auth().brokerAuth().mechanism()).isEqualTo("PLAIN");
        assertThat(config.auth().brokerAuth().username()).isEqualTo("gateway-service");
        assertThat(config.auth().brokerAuth().password()).isEqualTo("s3cret");
    }

    @Test
    void loadsAdminConfiguration() {
        // when
        BootstrapConfig config = loader.loadFromYaml("""
                admin:
                  enabled: true
                  host: 127.0.0.1
                  port: 8081
                """);

        // then
        assertThat(config.admin().enabled()).isTrue();
        assertThat(config.admin().host()).isEqualTo("127.0.0.1");
        assertThat(config.admin().port()).isEqualTo(8081);
        assertThat(config.admin().cors()).isNull();
    }

    @Test
    void loadsAdminCorsConfiguration() {
        // when
        BootstrapConfig config = loader.loadFromYaml("""
                admin:
                  enabled: true
                  host: 127.0.0.1
                  port: 8081
                  cors:
                    allowedOrigins:
                      - http://localhost:8080
                      - http://localhost:5173
                    allowedMethods:
                      - GET
                      - OPTIONS
                    allowedHeaders:
                      - Content-Type
                    allowCredentials: true
                    maxAge: 3600
                """);

        // then
        CorsConfig cors = config.admin().cors();
        assertThat(cors).isNotNull();
        assertThat(cors.allowedOrigins())
                .containsExactly("http://localhost:8080", "http://localhost:5173");
        assertThat(cors.allowedMethods()).containsExactly("GET", "OPTIONS");
        assertThat(cors.allowedHeaders()).containsExactly("Content-Type");
        assertThat(cors.allowCredentials()).isTrue();
        assertThat(cors.maxAge()).isEqualTo(3600L);
    }

    @Test
    void adminCorsDefaultsToDisabled() {
        // when
        BootstrapConfig config = loader.loadFromYaml("listeners:\n  - port: 9092\n");

        // then
        assertThat(config.admin().enabled()).isFalse();
        assertThat(config.admin().host()).isEqualTo("0.0.0.0");
        assertThat(config.admin().port()).isEqualTo(8080);
        assertThat(config.admin().cors()).isNull();
    }

    /// The SASL_SSL sample is left out: its stores only exist inside the compose setup.
    @ParameterizedTest
    @ValueSource(strings = {"gateway.yaml", "gateway-sasl.yaml"})
    void loadsTheDockerSamples(String file) {
        // given
        Path sample = Path.of("..", "docker", file);

        // when
        BootstrapConfig config = loader.load(sample);

        // then
        assertThat(config.defaultCluster())
                .withFailMessage(() -> "The sample " + sample + " did not load its cluster")
                .isNotNull();
    }

    @Test
    void namesTheFileWhenItIsInvalid(@TempDir Path dir) throws IOException {
        // given
        Path file = Files.writeString(dir.resolve("gateway.yaml"), "rbac:\n  roles: {}\n");

        // when / then
        assertThatThrownBy(() -> loader.load(file))
                .withFailMessage(() -> "The error did not name the invalid file " + file)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(file.toString())
                .hasMessageContaining("rbac");
    }

    @Test
    void loadsAdminPublicUrl() {
        // when
        BootstrapConfig config = loader.loadFromYaml("""
                admin:
                  enabled: true
                  port: 8081
                  publicUrl: https://kawa.example.com/
                """);

        // then
        assertThat(config.admin().resolvedPublicUrl())
                .withFailMessage(() -> "admin.publicUrl was not used as the public URL (trailing slash dropped): "
                        + config.admin().resolvedPublicUrl())
                .isEqualTo("https://kawa.example.com");
    }

    @Test
    void adminPublicUrlDefaultsToTheBindAddress() {
        // when
        BootstrapConfig config = loader.loadFromYaml("""
                admin:
                  enabled: true
                  host: 127.0.0.1
                  port: 8081
                """);

        // then
        assertThat(config.admin().publicUrl())
                .withFailMessage(() -> "admin.publicUrl was set although the config has none")
                .isNull();
        assertThat(config.admin().resolvedPublicUrl())
                .withFailMessage(() -> "public URL was not derived from the bind address: " + config.admin().resolvedPublicUrl())
                .isEqualTo("http://127.0.0.1:8081");
    }

    @Test
    void rejectsARelativeAdminPublicUrl() {
        // when / then
        assertThatThrownBy(() -> loader.loadFromYaml("""
                admin:
                  publicUrl: kawa.example.com
                """))
                .withFailMessage(() -> "a relative admin.publicUrl was accepted")
                .hasStackTraceContaining("admin.publicUrl must be an absolute http(s) URL");
    }

    @ParameterizedTest
    @ValueSource(strings = {"https://kawa.example.com/kawa", "https://kawa.example.com/kawa/", "https://kawa.example.com?x=1",
            "https://kawa.example.com#admin", "https://user@kawa.example.com"})
    void rejectsAnAdminPublicUrlThatIsNotAnOrigin(String publicUrl) {
        // when / then: OAuth discovery puts /.well-known/... right after the host, so kawa must be served at the root
        assertThatThrownBy(() -> loader.loadFromYaml("""
                admin:
                  publicUrl: %s
                """.formatted(publicUrl)))
                .withFailMessage(() -> "admin.publicUrl " + publicUrl + " was accepted although it is not just scheme, host and port")
                .hasStackTraceContaining("admin.publicUrl must be an absolute http(s) URL without path, query, fragment or user info");
    }

    @Test
    void acceptsAnAdminPublicUrlWithAPort() {
        // when
        BootstrapConfig config = loader.loadFromYaml("""
                admin:
                  publicUrl: http://localhost:8080/
                """);

        // then
        assertThat(config.admin().publicUrl())
                .withFailMessage(() -> "an origin with a port was not accepted as admin.publicUrl: " + config.admin().publicUrl())
                .isEqualTo("http://localhost:8080");
    }

    @Test
    void loadsNamedListenersEachWithItsOwnAdvertisedEndpoint() {
        // when
        BootstrapConfig config = loader.loadFromYaml("""
                listeners:
                  - name: internal
                    port: 9092
                    advertised:
                      host: kawa.kafka.svc
                      port: 9092
                  - name: external
                    port: 9094
                    advertised:
                      host: kafka.example.com
                      port: 443
                """);

        // then
        assertThat(config.listeners()).extracting(ListenerConfig::name)
                .withFailMessage(() -> "Listener names were not kept: " + config.listeners())
                .containsExactly("internal", "external");
        assertThat(config.listeners().get(0).advertised())
                .isEqualTo(new AdvertisedListener(null, "kawa.kafka.svc", 9092));
        assertThat(config.listeners().get(1).advertised())
                .isEqualTo(new AdvertisedListener(null, "kafka.example.com", 443));
    }

    @Test
    void rejectsTwoListenersWithTheSameNameAndNamesIt() {
        // when / then
        assertThatThrownBy(() -> loader.loadFromYaml("""
                listeners:
                  - name: external
                    port: 9092
                  - name: external
                    port: 9094
                """))
                .withFailMessage(() -> "Two listeners named 'external' were accepted")
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("external")
                .hasMessageContaining("duplicate");
    }

    @Test
    void mapsTheTopLevelAdvertisedEntryOntoTheSingleListener() {
        // when
        BootstrapConfig config = loader.loadFromYaml("""
                listeners:
                  - port: 9092
                advertised:
                  nodeId: 7
                  host: gw.example.com
                  port: 9092
                """);

        // then
        assertThat(config.listeners()).hasSize(1);
        assertThat(config.listeners().getFirst().advertised())
                .withFailMessage(() -> "The legacy advertised entry did not become the listener's advertised endpoint")
                .isEqualTo(new AdvertisedListener(7, "gw.example.com", 9092));
        assertThat(config.advertised()).isEqualTo(new AdvertisedListener(7, "gw.example.com", 9092));
    }

    @Test
    void namesTheFirstConfiguredClusterAsTheDefault() {
        // when
        BootstrapConfig config = loader.loadFromYaml("""
                listeners:
                  - port: 9092
                clusters:
                  zulu:
                    bootstrapServers:
                      - localhost:9093
                  alpha:
                    bootstrapServers:
                      - localhost:9094
                """);

        // then
        assertThat(config.defaultClusterName())
                .withFailMessage(() -> "The first configured cluster was not named, got " + config.defaultClusterName())
                .isEqualTo("zulu");
    }
}
