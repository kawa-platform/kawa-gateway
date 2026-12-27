package io.jonasg.kawa.http.flows;

import io.jonasg.kawa.http.configchange.Consistency;
import io.jonasg.kawa.http.web.Router;
import tools.jackson.databind.json.JsonMapper;

/// Serves `PUT /flows/settings`: replaces the data flows settings, whether or not the module is on.
final class PutFlowSettingsHandler implements Router.Handler {

    private final FlowSettingsService service;
    private final FlowSettingsConfigMapper mapper;
    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    PutFlowSettingsHandler(FlowSettingsService service, FlowSettingsConfigMapper mapper) {
        this.service = service;
        this.mapper = mapper;
    }

    @Override
    public Router.Response<?> handle(Router.Request request) {
        FlowSettingsRequest settingsReq;
        try {
            settingsReq = jsonMapper.readValue(request.body(), FlowSettingsRequest.class);
        } catch (Exception e) {
            return Router.Response.badRequest("invalid flow settings body: " + e.getMessage());
        }
        try {
            var consistency = Consistency.fromQueryParam(request.queryParams().get("consistency"));
            var settings = service.updateSettings(mapper.toDataFlowsConfig(settingsReq), consistency);
            return Router.Response.ok(mapper.toFlowSettingsView(settings));
        } catch (IllegalArgumentException e) {
            return Router.Response.badRequest(e.getMessage());
        }
    }
}
