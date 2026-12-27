package io.jonasg.kawa.dataflows;

import org.jspecify.annotations.Nullable;

import java.util.regex.Pattern;

/// Turns a `client.id` into the name of an application, so that the instances of one application count together.
public final class ClientIdNormalizer {

    private static final Pattern UUID_SUFFIX =
            Pattern.compile("-[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$");
    private static final Pattern NUMBER_SUFFIX = Pattern.compile("-[0-9]+$");
    /// What client libraries send when the application sets no `client.id`.
    private static final Pattern LIBRARY_DEFAULT =
            Pattern.compile("rdkafka|sarama|kgo|franz-go|(producer|adminclient)-[0-9]+|consumer-.+-[0-9]+");

    private static final String UUID = "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}";
    /// The clients of a Kafka Streams thread, after `client.id`, or after `application.id` and the process id.
    private static final Pattern STREAMS_THREAD = Pattern.compile("(.+?)(?:-" + UUID + ")?-(?:"
            + "StreamThread-[0-9]+-(?:consumer|restore-consumer|(?:[0-9]+_[0-9]+-)?producer)"
            + "|GlobalStreamThread(?:-global-consumer)?)");
    /// The process id is required here: without it any admin client of a `...-admin` id would match.
    private static final Pattern STREAMS_ADMIN = Pattern.compile("(.+)-" + UUID + "-admin");
    private static final Pattern CONNECT = Pattern.compile("connector-(?:consumer|producer|dlq-producer)-(.+)-[0-9]+");

    private ClientIdNormalizer() {
    }

    /// The application `clientId` names: the Kafka Streams application or Kafka Connect connector it belongs to, else
    /// without a trailing `-<uuid>` and then a trailing `-<digits>`, or `null`
    /// when there is no id or it is a library default.
    public static @Nullable String normalize(@Nullable String clientId) {
        if (clientId == null) {
            return null;
        }
        String framework = firstGroup(STREAMS_THREAD, clientId);
        if (framework == null) {
            framework = firstGroup(STREAMS_ADMIN, clientId);
        }
        if (framework == null) {
            framework = firstGroup(CONNECT, clientId);
        }
        if (framework != null) {
            return framework;
        }
        String name = UUID_SUFFIX.matcher(clientId).replaceFirst("");
        if (LIBRARY_DEFAULT.matcher(name).matches()) {
            return null;
        }
        name = NUMBER_SUFFIX.matcher(name).replaceFirst("");
        return name.isEmpty() ? null : name;
    }

    /// Whether `clientId` is one Kafka Streams gives its clients.
    static boolean isStreams(String clientId) {
        return STREAMS_THREAD.matcher(clientId).matches() || STREAMS_ADMIN.matcher(clientId).matches();
    }

    private static @Nullable String firstGroup(Pattern pattern, String clientId) {
        var matcher = pattern.matcher(clientId);
        return matcher.matches() ? matcher.group(1) : null;
    }
}
