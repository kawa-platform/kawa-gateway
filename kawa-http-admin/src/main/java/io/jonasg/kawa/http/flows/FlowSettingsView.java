package io.jonasg.kawa.http.flows;

/// The data flows settings as a response body.
///
/// @param retention how long a flow is remembered
record FlowSettingsView(String retention) {
}
