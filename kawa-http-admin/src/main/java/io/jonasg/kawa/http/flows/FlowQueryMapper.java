package io.jonasg.kawa.http.flows;

import io.jonasg.kawa.dataflows.Window;
import org.jspecify.annotations.Nullable;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/// Converts the query parameters of the flow reads.
///
/// Every method throws [IllegalArgumentException] on a value it does not accept.
final class FlowQueryMapper {

    Window toWindow(Map<String, String> query) {
        return Window.parse(query.getOrDefault("window", Window.H1.value()));
    }

    /// The virtual cluster asked for, `null` for all of them.
    @Nullable String toCluster(Map<String, String> query) {
        return decoded(query, "cluster");
    }

    int toHops(Map<String, String> query) {
        String hops = query.getOrDefault("hops", "1");
        if (!hops.matches("[1-5]")) {
            throw new IllegalArgumentException("hops must be an integer from 1 to 5, not '" + hops + "'");
        }
        return Integer.parseInt(hops);
    }

    /// The router leaves query values encoded. A blank value is no filter.
    private static @Nullable String decoded(Map<String, String> query, String name) {
        String value = query.get(name);
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return URLDecoder.decode(value, StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(name + " is not correctly URL encoded");
        }
    }
}
