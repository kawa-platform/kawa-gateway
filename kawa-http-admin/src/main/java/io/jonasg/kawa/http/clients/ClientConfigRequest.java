package io.jonasg.kawa.http.clients;

import org.jspecify.annotations.NullUnmarked;

/// A client upsert request. Group membership is not part of it: it is owned by `/rbac/groups`.
///
/// @param mechanism the SASL mechanism
/// @param password  the client password
@NullUnmarked
record ClientConfigRequest(
        String mechanism,
        String password
) {
}
