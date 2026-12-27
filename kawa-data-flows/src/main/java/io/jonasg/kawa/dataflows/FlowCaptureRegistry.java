package io.jonasg.kawa.dataflows;

import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/// The [ApiFlowCapture]s by api key.
final class FlowCaptureRegistry {

    private final Map<Short, ApiFlowCapture<?, ?>> captures;

    FlowCaptureRegistry(List<ApiFlowCapture<?, ?>> captures) {
        this.captures = captures.stream().collect(Collectors.toUnmodifiableMap(ApiFlowCapture::apiKey, Function.identity()));
    }

    @Nullable ApiFlowCapture<?, ?> get(int apiKey) {
        return captures.get((short) apiKey);
    }
}
