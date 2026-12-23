package io.jonasg.kawa.virtualtopic.filter;

import dev.cel.common.values.NullValue;
import dev.cel.common.values.SelectableValue;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/// A map whose absent keys read as a default value from `get` rather than raising a CEL "no such
/// key" error, while `has()` still sees them as absent.
///
/// CEL answers `has(m.k)` with `m.get("k") != null` for a plain [Map], which a defaulting `get`
/// always satisfies. As a [SelectableValue] the map answers presence from `containsKey` instead.
interface CelObject<V> extends Map<String, V>, SelectableValue<String> {

    @Override
    default Object select(String field) {
        return get(field);
    }

    @Override
    default Optional<Object> find(String field) {
        return containsKey(field) ? Optional.of(Objects.requireNonNullElse(get(field), NullValue.NULL_VALUE)) : Optional.empty();
    }
}
