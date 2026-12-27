package io.jonasg.kawa.dataflows;

import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/// Reads and writes the JSON records of the flows topic. Reading throws a [RuntimeException] on a record that is
/// not understood.
final class FlowRecordCodec {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private FlowRecordCodec() {
    }

    /// The identity of an edge, the same for every replica.
    ///
    /// @param to the target topic of a lineage edge, otherwise `null`
    record EdgeKey(
            String virtualCluster,
            FlowEdgeKind kind,
            String principal,
            @Nullable String application,
            String topic,
            @Nullable String group,
            @Nullable String to
    ) {
    }

    /// @param physicalTopic the topic on the broker behind the edge's topic
    /// @param clientIds     the raw `client.id`s seen
    /// @param hosts         the number of distinct client hosts seen
    record Edge(Instant firstSeen, Instant lastSeen, String physicalTopic, List<String> clientIds, int hosts) {
    }

    static EdgeKey key(String json) {
        JsonNode node = MAPPER.readTree(json);
        String type = required(node, "t");
        if (!"edge".equals(type)) {
            throw new IllegalArgumentException("unknown record type " + type);
        }
        FlowEdgeKind kind = switch (required(node, "kind")) {
            case "writes" -> FlowEdgeKind.WRITES;
            case "reads" -> FlowEdgeKind.READS;
            case "lineage" -> FlowEdgeKind.LINEAGE;
            default -> throw new IllegalArgumentException("unknown edge kind");
        };
        String group = optional(node, "group");
        String to = optional(node, "to");
        if (group != null && kind != FlowEdgeKind.READS || (to != null) != (kind == FlowEdgeKind.LINEAGE)) {
            throw new IllegalArgumentException("group or to does not fit the edge kind");
        }
        return new EdgeKey(required(node, "vc"), kind, required(node, "principal"), optional(node, "app"),
                required(node, "topic"), group, to);
    }

    static Edge edge(EdgeKey key, String json) {
        JsonNode node = MAPPER.readTree(json);
        String basis = optional(node, "basis");
        // inferred lineage is computed when the graph is read, never written
        if (basis != null && !"transaction".equals(basis)) {
            throw new IllegalArgumentException("unknown lineage basis " + basis);
        }
        String physical = optional(node, "physical");
        return new Edge(Instant.parse(required(node, "firstSeen")), Instant.parse(required(node, "lastSeen")),
                physical == null ? key.topic() : physical, strings(node, "clientIds"),
                node.has("hosts") ? (int) number(node, "hosts") : 0);
    }

    /// The fields are written in a fixed order: the key bytes are what compaction identifies a record by.
    static String encodeKey(EdgeKey edge) {
        ObjectNode node = MAPPER.createObjectNode();
        node.put("t", "edge");
        node.put("vc", edge.virtualCluster());
        node.put("kind", edge.kind().name().toLowerCase(Locale.ROOT));
        node.put("principal", edge.principal());
        putIfPresent(node, "app", edge.application());
        node.put("topic", edge.topic());
        putIfPresent(node, "group", edge.group());
        putIfPresent(node, "to", edge.to());
        return MAPPER.writeValueAsString(node);
    }

    static String encodeEdge(EdgeKey key, Edge edge) {
        ObjectNode node = MAPPER.createObjectNode();
        node.put("firstSeen", edge.firstSeen().toString());
        node.put("lastSeen", edge.lastSeen().toString());
        node.put("physical", edge.physicalTopic());
        if (key.kind() == FlowEdgeKind.LINEAGE) {
            node.put("basis", "transaction");
        }
        var clientIds = node.putArray("clientIds");
        edge.clientIds().forEach(clientIds::add);
        node.put("hosts", edge.hosts());
        node.put("v", 1);
        return MAPPER.writeValueAsString(node);
    }

    private static void putIfPresent(ObjectNode node, String field, @Nullable String value) {
        if (value != null) {
            node.put(field, value);
        }
    }

    private static String required(JsonNode node, String field) {
        String value = optional(node, field);
        if (value == null) {
            throw new IllegalArgumentException("missing " + field);
        }
        return value;
    }

    private static @Nullable String optional(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || value.isNull()) {
            return null;
        }
        if (!value.isString()) {
            throw new IllegalArgumentException(field + " is not a string");
        }
        return value.stringValue();
    }

    /// The strings of an array field, empty when the field is absent.
    private static List<String> strings(JsonNode node, String field) {
        JsonNode values = node.get(field);
        if (values == null || values.isNull()) {
            return List.of();
        }
        if (!values.isArray()) {
            throw new IllegalArgumentException(field + " is not an array");
        }
        var strings = new ArrayList<String>();
        for (JsonNode value : values) {
            if (!value.isString()) {
                throw new IllegalArgumentException(field + " does not hold strings only");
            }
            strings.add(value.stringValue());
        }
        return List.copyOf(strings);
    }

    private static double number(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || !value.isNumber()) {
            throw new IllegalArgumentException(field + " is not a number");
        }
        return value.doubleValue();
    }
}
