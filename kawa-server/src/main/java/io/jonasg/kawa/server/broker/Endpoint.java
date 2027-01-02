package io.jonasg.kawa.server.broker;

import org.apache.kafka.common.utils.Utils;

/// A host and port the gateway connects to: a bootstrap server, or a broker the cache knows.
/// An IPv6 host is kept without its brackets.
public record Endpoint(String host, int port) {

    private static final int MAX_PORT = 65_535;

    /// The endpoint of a configured bootstrap address, `host:port` or `scheme://host:port`, keeping
    /// its host name as written. An IPv6 host is written as `[::1]:9092`.
    ///
    /// @throws IllegalArgumentException when `address` is not of that form
    public static Endpoint parse(String address) {
        try {
            var host = Utils.getHost(address);
            var port = Utils.getPort(address);
            if (host != null && port != null && port <= MAX_PORT) {
                return new Endpoint(host, port);
            }
        } catch (NumberFormatException _) {
            // more digits than an int holds: as invalid as the cases below
        }
        throw new IllegalArgumentException("Invalid bootstrap server: " + address);
    }

    @Override
    public String toString() {
        return Utils.formatAddress(host, port);
    }
}
