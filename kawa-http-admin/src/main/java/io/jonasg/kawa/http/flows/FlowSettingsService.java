package io.jonasg.kawa.http.flows;

import io.jonasg.kawa.config.DataFlowsConfig;
import io.jonasg.kawa.config.DynamicConfigRepository;
import io.jonasg.kawa.http.configchange.Consistency;
import io.jonasg.kawa.http.configchange.ConsistencyAwareUpdater;

/// Owns reading and writing the data flows section of the gateway config snapshot.
public final class FlowSettingsService {

    private final DynamicConfigRepository repository;
    private final ConsistencyAwareUpdater updater;

    public FlowSettingsService(DynamicConfigRepository repository) {
        this.repository = repository;
        this.updater = new ConsistencyAwareUpdater(repository);
    }

    DataFlowsConfig getSettings() {
        return repository.getActiveConfigOrEmpty().dataFlows();
    }

    DataFlowsConfig updateSettings(DataFlowsConfig settings, Consistency consistency) {
        updater.update(consistency, config -> config.updateDataFlows(settings));
        return settings;
    }
}
