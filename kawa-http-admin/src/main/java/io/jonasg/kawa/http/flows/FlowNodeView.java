package io.jonasg.kawa.http.flows;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.jonasg.kawa.dataflows.FlowIdentity;
import org.jspecify.annotations.Nullable;

import java.util.List;

/// A node of the flow graph. `virtual` and `physical` are for topics; `unidentified` and `identities` for
/// applications.
@JsonInclude(JsonInclude.Include.NON_NULL)
record FlowNodeView(
        String id,
        String kind,
        String label,
        String virtualCluster,
        @Nullable Boolean virtual,
        @Nullable String physical,
        @Nullable Boolean unidentified,
        @Nullable List<FlowIdentity> identities
) {
}
