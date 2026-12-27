package io.jonasg.kawa.http.cluster;

import io.jonasg.kawa.http.web.Router;

/// Registers the `/cluster` route, backed by a [ClusterProbe], on a [Router].
public final class ClusterRoutes {

    private ClusterRoutes() {
    }

    public static void register(Router router, ClusterProbe probe) {
        router.get("/cluster", new GetClusterHandler(probe));
    }
}
