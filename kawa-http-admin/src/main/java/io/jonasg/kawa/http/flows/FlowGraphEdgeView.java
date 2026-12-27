package io.jonasg.kawa.http.flows;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.jspecify.annotations.Nullable;

import java.time.Instant;

@JsonInclude(JsonInclude.Include.NON_NULL)
record FlowGraphEdgeView(
        String from,
        String to,
        String kind,
        @Nullable Instant firstSeen,
        @Nullable Instant lastSeen,
        @Nullable String group,
        @Nullable String basis,
        @Nullable String via
) {
}
