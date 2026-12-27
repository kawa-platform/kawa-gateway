package io.jonasg.kawa.http.flows;

import io.jonasg.kawa.http.web.Router;

/// Serves `GET /flows/settings`: the data flows settings, whether or not the module is on.
final class GetFlowSettingsHandler implements Router.Handler {

    private final FlowSettingsService service;
    private final FlowSettingsConfigMapper mapper;

    GetFlowSettingsHandler(FlowSettingsService service, FlowSettingsConfigMapper mapper) {
        this.service = service;
        this.mapper = mapper;
    }

    @Override
    public Router.Response<?> handle(Router.Request request) {
        return Router.Response.ok(mapper.toFlowSettingsView(service.getSettings()));
    }
}
