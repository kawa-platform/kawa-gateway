package io.jonasg.kawa.dataflows;

import java.time.Duration;

/// How far back a [FlowGraph] looks.
public enum Window {
    M15("15m", Duration.ofMinutes(15)),
    H1("1h", Duration.ofHours(1)),
    H24("24h", Duration.ofHours(24)),
    D7("7d", Duration.ofDays(7)),
    D30("30d", Duration.ofDays(30));

    private final String value;
    private final Duration duration;

    Window(String value, Duration duration) {
        this.value = value;
        this.duration = duration;
    }

    /// The window as it is written, such as `1h`.
    public String value() {
        return value;
    }

    public Duration duration() {
        return duration;
    }

    /// @throws IllegalArgumentException when `value` is not `15m`, `1h`, `24h`, `7d` or `30d`
    public static Window parse(String value) {
        for (Window window : values()) {
            if (window.value.equals(value)) {
                return window;
            }
        }
        throw new IllegalArgumentException("window must be one of 15m, 1h, 24h, 7d or 30d, not '" + value + "'");
    }
}
