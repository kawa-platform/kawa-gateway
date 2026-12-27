package io.jonasg.kawa.http.flows;

import io.jonasg.kawa.http.web.Router;

import java.util.function.BooleanSupplier;

/// What the flow reads share: `404` while the data flows module is off, `400` for a bad query parameter.
abstract class FlowReadHandler implements Router.Handler {

    private final BooleanSupplier moduleEnabled;

    FlowReadHandler(BooleanSupplier moduleEnabled) {
        this.moduleEnabled = moduleEnabled;
    }

    @Override
    public final Router.Response<?> handle(Router.Request request) {
        if (!moduleEnabled.getAsBoolean()) {
            return Router.Response.notFound("the data-flows module is off");
        }
        try {
            return read(request);
        } catch (IllegalArgumentException e) {
            return Router.Response.badRequest(e.getMessage());
        }
    }

    abstract Router.Response<?> read(Router.Request request);
}
