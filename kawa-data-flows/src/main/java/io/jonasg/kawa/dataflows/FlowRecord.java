package io.jonasg.kawa.dataflows;

import org.jspecify.annotations.Nullable;

/// A record to write to the flows topic.
///
/// @param value `null` for a tombstone
public record FlowRecord(String key, @Nullable String value) {
}
