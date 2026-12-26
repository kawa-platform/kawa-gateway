package io.jonasg.kawa.it;

import io.jonasg.kawa.config.BootstrapConfig;
import io.jonasg.kawa.config.BootstrapConfigLoader;
import io.jonasg.kawa.config.ListenerConfig;
import org.apache.kafka.clients.admin.NewTopic;

import java.io.IOException;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static io.jonasg.kawa.test.KawaAssertions.assertThat;

/// Shared lifecycle for the `/metrics` ITs: a gateway whose admin port is picked up front (the admin server may be
/// disabled, so there is no bound port to ask) and whose bootstrap, including the `metrics` section, is loaded from
/// YAML the way a deployment supplies it. The admin API, when enabled, keeps its default `oauth` authentication.
abstract class MetricsTestSupport extends GatewayTestSupport {

    protected static final String TOPIC = "metrics-it";

    private final int adminPort = freePort();
    private final int metricsPort = freePort();
    private final HttpClient http = HttpClient.newHttpClient();

    /// Whether the admin API is enabled; when not, a health-only server holds the admin port.
    protected abstract boolean adminEnabled();

    /// The value of `metrics.enabled` in the bootstrap YAML.
    protected abstract boolean metricsEnabled();

    /// Whether `metrics.port` (and `metrics.host`) is set to a port of its own, other than the admin port; by default
    /// `/metrics` is served on the admin port.
    protected boolean ownMetricsPort() {
        return false;
    }

    @Override
    protected BootstrapConfig bootstrapConfig(ListenerConfig listener) {
        return new BootstrapConfigLoader().loadFromYaml("""
                listeners:
                  - host: %s
                    port: %d
                clusters:
                  default:
                    bootstrapServers:
                      - "%s"
                advertised:
                  nodeId: 1
                  host: localhost
                  port: 0
                configTopic: %s
                admin:
                  enabled: %b
                  host: 127.0.0.1
                  port: %d
                  publicUrl: "http://127.0.0.1:%d"
                  auth:
                    bootstrapUser:
                      username: admin@kawa
                      password: s3cret
                    settings:
                      loginUrl: "http://localhost:5173/admin/login"
                      redirectUris: "http://localhost:5173/admin/auth/callback"
                metrics:
                  enabled: %b
                %s""".formatted(listener.host(), listener.port(), brokerBootstrap, CONFIG_TOPIC,
                adminEnabled(), adminPort, adminPort, metricsEnabled(),
                ownMetricsPort() ? "  host: 127.0.0.1\n  port: " + metricsPort + "\n" : ""));
    }

    @Override
    protected List<NewTopic> initialTopics() {
        return List.of(new NewTopic(TOPIC, 1, (short) 1));
    }

    /// A GET on the admin port without credentials.
    protected HttpResponse<String> get(String path) throws Exception {
        return get(adminPort, path);
    }

    /// A GET without credentials where a scraper looks for `/metrics`: the metrics port when the gateway has one
    /// of its own, else the admin port.
    protected HttpResponse<String> getMetrics(String path) throws Exception {
        return get(ownMetricsPort() ? metricsPort : adminPort, path);
    }

    /// Whether a TCP connection to the metrics port is refused.
    protected boolean metricsPortRefusesConnections() {
        try (var socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", metricsPort), 2000);
            return false;
        } catch (ConnectException e) {
            return true;
        } catch (IOException e) {
            throw new IllegalStateException("unexpected failure probing the metrics port", e);
        }
    }

    private HttpResponse<String> get(int port, String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    /// Waits until the gateway has loaded its config and cluster view, so a `404` or a scrape is not just the
    /// server still starting.
    protected void awaitReady() {
        eventually(() -> assertThat(get("/health/ready"))
                .withFailMessage(() -> "The gateway never became ready on the admin port")
                .hasStatusCode(200));
    }

    /// Scrapes `/metrics` without credentials and parses the Prometheus text.
    protected Scrape scrape() throws Exception {
        var response = getMetrics("/metrics");
        assertThat(response).hasStatusCode(200);
        return new Scrape(response.body());
    }

    private static int freePort() {
        try (var socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException("no free port for the admin address", e);
        }
    }

    /// The samples of one Prometheus text scrape. Label values are matched ignoring case, as the api
    /// label (`Produce`, `Fetch`) is the gateway's choice of spelling.
    protected static final class Scrape {

        private static final Pattern SAMPLE = Pattern.compile("^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\\{(.*)})?\\s+(\\S+)(?:\\s+\\d+)?$");
        private static final Pattern LABEL = Pattern.compile("([a-zA-Z_][a-zA-Z0-9_]*)=\"((?:[^\"\\\\]|\\\\.)*)\"");

        private final List<Sample> samples = new ArrayList<>();

        Scrape(String text) {
            for (String line : text.split("\n")) {
                if (line.isBlank() || line.startsWith("#")) {
                    continue;
                }
                var matcher = SAMPLE.matcher(line.strip());
                if (!matcher.matches()) {
                    continue;
                }
                Map<String, String> labels = new LinkedHashMap<>();
                if (matcher.group(2) != null) {
                    var labelMatcher = LABEL.matcher(matcher.group(2));
                    while (labelMatcher.find()) {
                        labels.put(labelMatcher.group(1), labelMatcher.group(2));
                    }
                }
                samples.add(new Sample(matcher.group(1), labels, Double.parseDouble(matcher.group(3))));
            }
        }

        /// Whether any sample is named `name`.
        boolean has(String name) {
            return samples.stream().anyMatch(sample -> sample.name().equals(name));
        }

        /// Whether any sample is named `name` with labels that include `labelName=labelValue`.
        boolean has(String name, String labelName, String labelValue) {
            return matching(name, labelName, labelValue).findAny().isPresent();
        }

        /// The sum of the samples named `name` whose labels include `labelName=labelValue`.
        double sum(String name, String labelName, String labelValue) {
            return matching(name, labelName, labelValue).mapToDouble(Sample::value).sum();
        }

        /// The finite `le` upper bounds of the histogram bucket samples named `name`.
        List<Double> bucketBounds(String name) {
            return samples.stream()
                    .filter(sample -> sample.name().equals(name))
                    .map(sample -> sample.labels().get("le"))
                    .filter(bound -> bound != null && !bound.equals("+Inf"))
                    .map(Double::parseDouble)
                    .toList();
        }

        private Stream<Sample> matching(String name, String labelName, String labelValue) {
            return samples.stream()
                    .filter(sample -> sample.name().equals(name))
                    .filter(sample -> labelValue.equalsIgnoreCase(sample.labels().get(labelName)));
        }

        /// The sum of every sample named `name`.
        double sum(String name) {
            return samples.stream().filter(sample -> sample.name().equals(name)).mapToDouble(Sample::value).sum();
        }

        private record Sample(String name, Map<String, String> labels, double value) {
        }
    }
}
