package io.jonasg.kawa.dataflows;

/// A principal and a raw `client.id` it connected with.
public record FlowIdentity(String principal, String clientId) {
}
