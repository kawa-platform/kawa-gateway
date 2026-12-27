package io.jonasg.kawa.http.cluster;

import io.jonasg.kawa.core.cluster.MetadataCache;
import io.jonasg.kawa.http.web.Router;
import org.jspecify.annotations.Nullable;

/// `GET /cluster`: the upstream cluster and whether the gateway has a current view of it. Always
/// `200`; `connected` is `false` while the view is older than [MetadataCache#MAX_VIEW_AGE] or was
/// never loaded.
final class GetClusterHandler implements Router.Handler {

    private final ClusterProbe probe;

    GetClusterHandler(ClusterProbe probe) {
        this.probe = probe;
    }

    @Override
    public Router.Response<?> handle(Router.Request request) {
        boolean connected = probe.timeSinceRefresh()
                .filter(age -> age.compareTo(MetadataCache.MAX_VIEW_AGE) <= 0)
                .isPresent();
        return Router.Response.ok(new ClusterView(probe.name(), probe.clusterId().orElse(null), connected));
    }

    record ClusterView(String name, @Nullable String clusterId, boolean connected) {
    }
}
