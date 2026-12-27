package io.jonasg.kawa.mcp.flows;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.jspecify.annotations.Nullable;

import java.util.List;

/// The `get_application_flows` result: what an application reads and writes.
///
/// @param window       the window looked at, e.g. `7d`
/// @param warnings     what makes the answer incomplete
/// @param applications one entry per principal the application name was seen under
record ApplicationFlowsView(String window, List<String> warnings, List<ApplicationView> applications) {

    /// The JSON Schema of an [ApplicationFlowsView], published as the tool's `outputSchema`.
    static final String SCHEMA = """
            {
              "type": "object",
              "properties": {
                "window": { "type": "string" },
                "warnings": { "type": "array", "items": { "type": "string" } },
                "applications": {
                  "type": "array",
                  "items": {
                    "type": "object",
                    "properties": {
                      "application": { "type": "string" },
                      "principal": { "type": "string" },
                      "reads": {
                        "type": "array",
                        "items": {
                          "type": "object",
                          "properties": {
                            "topic": { "type": "string" },
                            "physicalTopic": { "type": "string" },
                            "group": { "type": "string" },
                            "firstSeen": { "type": "string", "format": "date-time" },
                            "lastSeen": { "type": "string", "format": "date-time" }
                          },
                          "required": ["topic"],
                          "additionalProperties": false
                        }
                      },
                      "writes": {
                        "type": "array",
                        "items": {
                          "type": "object",
                          "properties": {
                            "topic": { "type": "string" },
                            "physicalTopic": { "type": "string" },
                            "firstSeen": { "type": "string", "format": "date-time" },
                            "lastSeen": { "type": "string", "format": "date-time" }
                          },
                          "required": ["topic"],
                          "additionalProperties": false
                        }
                      },
                      "lineage": {
                        "type": "array",
                        "items": {
                          "type": "object",
                          "properties": {
                            "from": { "type": "string" },
                            "to": { "type": "string" },
                            "basis": { "type": "string", "enum": ["transaction", "inferred"] },
                            "firstSeen": { "type": "string", "format": "date-time" },
                            "lastSeen": { "type": "string", "format": "date-time" }
                          },
                          "required": ["from", "to", "basis"],
                          "additionalProperties": false
                        }
                      }
                    },
                    "required": ["application", "principal", "reads", "writes", "lineage"],
                    "additionalProperties": false
                  }
                }
              },
              "required": ["window", "warnings", "applications"],
              "additionalProperties": false
            }
            """;

    /// One application under one principal.
    ///
    /// @param application the `client.id`, or `unnamed client` when the principal set none
    /// @param reads       the topics it reads
    /// @param writes      the topics it writes
    /// @param lineage     which topics' records it moves into which
    record ApplicationView(String application, String principal, List<ReadView> reads, List<WriteView> writes,
                           List<LineageView> lineage) {
    }

    /// @param topic         the topic as the application names it
    /// @param physicalTopic the physical topic behind it, when `topic` is a virtual topic
    /// @param group         the consumer group, when known
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record ReadView(String topic, @Nullable String physicalTopic, @Nullable String group, @Nullable String firstSeen,
                    @Nullable String lastSeen) {
    }

    /// @param topic         the topic as the application names it
    /// @param physicalTopic the physical topic behind it, when `topic` is a virtual topic
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record WriteView(String topic, @Nullable String physicalTopic, @Nullable String firstSeen, @Nullable String lastSeen) {
    }

    /// @param basis `transaction` when seen in a transaction, `inferred` when it reads one topic and writes the other
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record LineageView(String from, String to, String basis, @Nullable String firstSeen, @Nullable String lastSeen) {
    }
}
