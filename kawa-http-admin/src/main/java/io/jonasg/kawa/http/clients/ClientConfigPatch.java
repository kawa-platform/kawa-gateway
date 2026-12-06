package io.jonasg.kawa.http.clients;

/// A partial update for a single auth client. Fields not supplied are preserved as-is.
///
/// @param mechanism the new SASL mechanism, or `null` to keep the current one
/// @param password  the new password, or `null` to keep the current one
record ClientConfigPatch(
        String mechanism,
        String password
) {

    ClientConfigRequest toRequest() {
        return new ClientConfigRequest(mechanism, password);
    }
}
