package io.jonasg.kawa.mcp.flows;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.jspecify.annotations.Nullable;

import java.util.List;

/// The `get_topic_flows` result: who writes and reads a topic, and what lies downstream of it.
///
/// @param topic      the topic asked about
/// @param window     the window looked at, e.g. `7d`
/// @param warnings   what makes the answer incomplete
/// @param writers    the applications writing the topic, under the names they use
/// @param readers    the applications reading the topic, under the names they use
/// @param lineageIn  the topics whose records end up in this one
/// @param lineageOut the topics this one's records end up in
/// @param downstream chains of labels: a reading application, a topic it writes, an application reading that topic, and so on
record TopicFlowsView(
        String topic,
        String window,
        List<String> warnings,
        List<ClientView> writers,
        List<ClientView> readers,
        List<LineageView> lineageIn,
        List<LineageView> lineageOut,
        List<List<String>> downstream
) {

    /// The JSON Schema of a [TopicFlowsView], published as the tool's `outputSchema`.
    static final String SCHEMA = """
            {
              "type": "object",
              "properties": {
                "topic": { "type": "string" },
                "window": { "type": "string" },
                "warnings": { "type": "array", "items": { "type": "string" } },
                "writers": { "type": "array", "items": { "$ref": "#/$defs/client" } },
                "readers": { "type": "array", "items": { "$ref": "#/$defs/client" } },
                "lineageIn": { "type": "array", "items": { "$ref": "#/$defs/lineage" } },
                "lineageOut": { "type": "array", "items": { "$ref": "#/$defs/lineage" } },
                "downstream": { "type": "array", "items": { "type": "array", "items": { "type": "string" } } }
              },
              "required": ["topic", "window", "warnings", "writers", "readers", "lineageIn", "lineageOut", "downstream"],
              "additionalProperties": false,
              "$defs": {
                "client": {
                  "type": "object",
                  "properties": {
                    "application": { "type": "string" },
                    "principal": { "type": "string" },
                    "topic": { "type": "string" },
                    "physicalTopic": { "type": "string" },
                    "group": { "type": "string" },
                    "firstSeen": { "type": "string", "format": "date-time" },
                    "lastSeen": { "type": "string", "format": "date-time" }
                  },
                  "required": ["application", "principal", "topic"],
                  "additionalProperties": false
                },
                "lineage": {
                  "type": "object",
                  "properties": {
                    "topic": { "type": "string" },
                    "application": { "type": "string" },
                    "basis": { "type": "string", "enum": ["transaction", "inferred"] }
                  },
                  "required": ["topic", "application", "basis"],
                  "additionalProperties": false
                }
              }
            }
            """;

    /// A writer or reader of the topic.
    ///
    /// @param application   the `client.id` of the application, or `unnamed client` when it set none
    /// @param principal     who it authenticates as
    /// @param topic         the topic as the client names it
    /// @param physicalTopic the physical topic behind it, when `topic` is a virtual topic
    /// @param group         the consumer group of a reader, when known
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record ClientView(
            String application,
            String principal,
            String topic,
            @Nullable String physicalTopic,
            @Nullable String group,
            @Nullable String firstSeen,
            @Nullable String lastSeen
    ) {
    }

    /// A link from one topic to another by way of an application.
    ///
    /// @param topic       the other topic: the source in `lineageIn`, the target in `lineageOut`
    /// @param application the application moving the records
    /// @param basis       `transaction` when seen in a transaction, `inferred` when it reads one topic and writes the other
    record LineageView(String topic, String application, String basis) {
    }
}
