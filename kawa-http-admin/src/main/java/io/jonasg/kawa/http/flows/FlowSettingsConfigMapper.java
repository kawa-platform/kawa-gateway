package io.jonasg.kawa.http.flows;

import io.jonasg.kawa.config.DataFlowsConfig;
import org.jspecify.annotations.Nullable;

import java.util.regex.Pattern;

/// Converts between the `/flows/settings` transport types and [DataFlowsConfig].
final class FlowSettingsConfigMapper {

    private static final Pattern RETENTION = Pattern.compile("[1-9][0-9]*[mhd]");

    /// A settings request as the config record.
    ///
    /// @throws IllegalArgumentException when `retention` is missing or not a positive integer followed by `m`, `h` or `d`
    DataFlowsConfig toDataFlowsConfig(@Nullable FlowSettingsRequest request) {
        var retention = request == null ? null : request.retention();
        if (retention == null || !retention.isString() || !RETENTION.matcher(retention.stringValue()).matches()) {
            throw new IllegalArgumentException(
                    "flow settings: retention must be a positive integer followed by m, h or d, such as '30d'");
        }
        return new DataFlowsConfig(retention.stringValue());
    }

    FlowSettingsView toFlowSettingsView(DataFlowsConfig config) {
        return new FlowSettingsView(config.retention());
    }
}
