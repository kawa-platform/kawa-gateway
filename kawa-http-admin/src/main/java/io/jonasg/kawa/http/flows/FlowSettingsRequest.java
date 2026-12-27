package io.jonasg.kawa.http.flows;

import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;

/// A `PUT /flows/settings` body. Validated and converted by [FlowSettingsConfigMapper].
///
/// @param retention how long a flow is remembered; required. Read as raw JSON so a non-string gets the mapper's message
record FlowSettingsRequest(@Nullable JsonNode retention) {
}
