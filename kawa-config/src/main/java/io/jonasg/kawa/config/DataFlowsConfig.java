package io.jonasg.kawa.config;

import org.jspecify.annotations.Nullable;

import java.time.Duration;

/// Settings of the data flows module ([ModuleId#DATA_FLOWS]).
///
/// @param retention how long a flow is remembered, `<positive integer><m|h|d>` (defaults to [#DEFAULT_RETENTION])
public record DataFlowsConfig(@Nullable String retention) {

    public static final String DEFAULT_RETENTION = "30d";

    public DataFlowsConfig {
        if (retention == null) {
            retention = DEFAULT_RETENTION;
        }
    }

    /// [#retention] as a duration. A number too long to count with keeps flows for ever; any other value the admin
    /// API would have refused counts as the default.
    public Duration retentionDuration() {
        if (retention.matches("[1-9][0-9]{9,}[mhd]")) {
            return Duration.ofSeconds(Long.MAX_VALUE);
        }
        String value = retention.matches("[1-9][0-9]{0,8}[mhd]") ? retention : DEFAULT_RETENTION;
        long amount = Long.parseLong(value.substring(0, value.length() - 1));
        return switch (value.charAt(value.length() - 1)) {
            case 'm' -> Duration.ofMinutes(amount);
            case 'h' -> Duration.ofHours(amount);
            default -> Duration.ofDays(amount);
        };
    }
}
