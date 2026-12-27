package io.jonasg.kawa.dataflows;

import org.jspecify.annotations.Nullable;

/// Whose traffic an edge is.
///
/// @param defaultClientId the `client.id` of a producer that derived it from its `transactional.id`, which names no
///                        application ([Transactions#named]), otherwise `null`
record Client(String virtualCluster, String principal, @Nullable String application, @Nullable String defaultClientId) {

    Client(String virtualCluster, String principal, @Nullable String application) {
        this(virtualCluster, principal, application, null);
    }
}
