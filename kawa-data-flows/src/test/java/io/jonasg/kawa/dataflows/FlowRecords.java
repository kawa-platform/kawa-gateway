package io.jonasg.kawa.dataflows;

import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.List;
import java.util.stream.Collectors;

/// Builds flows topic records exactly as DESIGN.md §7 defines them: JSON with a fixed field order and no whitespace.
/// A field that does not apply (`app` of an unidentified application, `to`, `group`, `basis`) is left out.
final class FlowRecords {

    /// The identity of an edge.
    record EdgeId(String virtualCluster, String kind, String principal, @Nullable String app, String topic,
                  @Nullable String to, @Nullable String group) {

        static EdgeId writes(String principal, @Nullable String app, String topic) {
            return new EdgeId("default", "writes", principal, app, topic, null, null);
        }

        static EdgeId reads(String principal, @Nullable String app, String topic, @Nullable String group) {
            return new EdgeId("default", "reads", principal, app, topic, null, group);
        }

        static EdgeId lineage(String principal, @Nullable String app, String topic, String to) {
            return new EdgeId("default", "lineage", principal, app, topic, to, null);
        }

        EdgeId in(String cluster) {
            return new EdgeId(cluster, kind, principal, app, topic, to, group);
        }
    }

    private FlowRecords() {
    }

    static String edgeKey(EdgeId edge) {
        return "{\"t\":\"edge\"," + identity(edge) + "}";
    }

    /// The key of the rate records an earlier build wrote.
    static String legacyRateKey(String instance, EdgeId edge) {
        return "{\"t\":\"rate\",\"instance\":" + quote(instance) + "," + identity(edge) + "}";
    }

    static String edgeValue(Instant firstSeen, Instant lastSeen, String physical, @Nullable String basis,
                            List<String> clientIds, int hosts) {
        return "{\"firstSeen\":" + quote(firstSeen.toString())
                + ",\"lastSeen\":" + quote(lastSeen.toString())
                + ",\"physical\":" + quote(physical)
                + optional("basis", basis)
                + ",\"clientIds\":" + clientIds.stream().map(FlowRecords::quote).collect(Collectors.joining(",", "[", "]"))
                + ",\"hosts\":" + hosts
                + ",\"v\":1}";
    }

    private static String identity(EdgeId edge) {
        return "\"vc\":" + quote(edge.virtualCluster())
                + ",\"kind\":" + quote(edge.kind())
                + ",\"principal\":" + quote(edge.principal())
                + optional("app", edge.app())
                + ",\"topic\":" + quote(edge.topic())
                + optional("to", edge.to())
                + optional("group", edge.group());
    }

    private static String optional(String field, @Nullable String value) {
        return value == null ? "" : ",\"" + field + "\":" + quote(value);
    }

    private static String quote(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }
}
