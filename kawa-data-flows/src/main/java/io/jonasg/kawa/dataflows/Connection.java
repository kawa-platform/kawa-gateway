package io.jonasg.kawa.dataflows;

import org.jspecify.annotations.Nullable;

/// The identity of one client connection, resolved once and reused for its requests.
record Connection(Client client, @Nullable String clientId, @Nullable String host) {
}
