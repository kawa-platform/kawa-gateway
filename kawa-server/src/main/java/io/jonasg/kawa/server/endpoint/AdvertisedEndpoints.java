package io.jonasg.kawa.server.endpoint;

import io.jonasg.kawa.config.AdvertisedListener;

import org.jspecify.annotations.Nullable;

import java.util.Map;

/// The endpoint to advertise to the client of a request: the one of the listener it connected on,
/// or the fallback when the connection has no listener name.
public final class AdvertisedEndpoints {

    private final Map<String, AdvertisedListener> byListener;
    private final @Nullable AdvertisedListener fallback;

    private AdvertisedEndpoints(Map<String, AdvertisedListener> byListener, @Nullable AdvertisedListener fallback) {
        this.byListener = Map.copyOf(byListener);
        this.fallback = fallback;
    }

    /// An endpoint per listener name; a connection without a listener name gets `fallback`.
    public static AdvertisedEndpoints byListener(Map<String, AdvertisedListener> byListener, @Nullable AdvertisedListener fallback) {
        return new AdvertisedEndpoints(byListener, fallback);
    }

    public AdvertisedListener forListener(@Nullable String name) {
        if (name == null) {
            if (fallback == null) {
                throw new IllegalStateException("The connection has no listener name and there is no default endpoint");
            }
            return fallback;
        }
        var advertised = byListener.get(name);
        if (advertised == null) {
            throw new IllegalStateException("No advertised endpoint for listener '" + name + "'");
        }
        return advertised;
    }
}
