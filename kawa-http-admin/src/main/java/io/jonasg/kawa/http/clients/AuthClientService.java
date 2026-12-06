package io.jonasg.kawa.http.clients;

import io.jonasg.kawa.config.ClientConfig;
import io.jonasg.kawa.config.DynamicConfig;
import io.jonasg.kawa.config.DynamicConfigRepository;
import io.jonasg.kawa.config.HashedPassword;
import io.jonasg.kawa.config.Mechanism;
import io.jonasg.kawa.config.RbacConfig;
import io.jonasg.kawa.http.configchange.Consistency;
import io.jonasg.kawa.http.configchange.ConsistencyAwareUpdater;
import io.jonasg.kawa.http.configchange.NotFoundException;
import io.jonasg.kawa.http.configchange.Ownership;
import io.jonasg.kawa.plugin.auth.KawaPrincipal;

import java.util.Map;
import java.util.stream.Collectors;

/// Owns the auth client section of the gateway config snapshot. Client writes never touch group
/// membership, which is owned by `/rbac/groups`; only deleting a client removes it from every group.
/// Every write honours [Ownership]: a managed client only changes through its owner.
public final class AuthClientService {

    private static final String KIND = "client";

    private final DynamicConfigRepository repository;
    private final ConsistencyAwareUpdater updater;

    public AuthClientService(DynamicConfigRepository repository) {
        this.repository = repository;
        this.updater = new ConsistencyAwareUpdater(repository);
    }

    Map<String, ClientConfig> listClients() {
        return repository.getActiveConfigOrEmpty().auth().clients();
    }

    ClientConfig upsertClient(KawaPrincipal caller, String name, ClientConfigRequest request, Consistency consistency) {
        ClientConfig client = ClientConfig.fromPlaintext(request.mechanism(), request.password()).withManagedBy(Ownership.stamp(caller));
        updater.update(consistency, config -> updateClient(config, caller, name, client));
        return client;
    }

    ClientConfig updateClient(KawaPrincipal caller, String name, ClientConfigPatch patch, Consistency consistency) {
        DynamicConfig base = repository.getActiveConfigOrEmpty();
        ClientConfig current = base.auth().clients().get(name);
        if (current == null) {
            throw new NotFoundException("client '" + name + "' not found");
        }
        ClientConfigRequest body = patch.toRequest();
        if (body.mechanism() == null && body.password() == null) {
            throw new IllegalArgumentException("no fields to patch");
        }
        String mechanism = body.mechanism() == null ? current.mechanism() : body.mechanism();
        HashedPassword password = body.password() == null
                ? current.password()
                : HashedPassword.fromPlaintext(Mechanism.fromWireName(mechanism), body.password());
        ClientConfig client = new ClientConfig(mechanism, password, Ownership.stamp(caller));
        updater.update(consistency, config -> updateClient(config, caller, name, client));
        return client;
    }

    void deleteClient(KawaPrincipal caller, String name, Consistency consistency) {
        if (!repository.getActiveConfigOrEmpty().auth().clients().containsKey(name)) {
            throw new NotFoundException("client '" + name + "' not found");
        }
        updater.update(consistency, config -> {
            requireClientOwner(config, name, caller);
            config.rbac().groups().forEach((groupName, group) -> {
                if (group.clients().contains(name)) {
                    Ownership.requireOwner("group", groupName, group.managedBy(), caller);
                }
            });
            var groups = config.rbac().groups().entrySet().stream().collect(
                    Collectors.toMap(
                            Map.Entry::getKey,
                            entry -> entry.getValue().removeClient(name)));
            return config.updateAuth(config.auth().removeClient(name))
                    .updateRbac(new RbacConfig(config.rbac().roles(), groups));
        });
    }

    /// Clears the client's owner. Only the owner may release it; an unmanaged client is left as is.
    void releaseClient(KawaPrincipal caller, String name, Consistency consistency) {
        ClientConfig current = repository.getActiveConfigOrEmpty().auth().clients().get(name);
        if (current == null) {
            throw new NotFoundException("client '" + name + "' not found");
        }
        if (current.managedBy() == null) {
            return;
        }
        updater.update(consistency, config -> {
            ClientConfig client = config.auth().clients().get(name);
            if (client == null) {
                throw new NotFoundException("client '" + name + "' not found");
            }
            Ownership.requireOwner(KIND, name, client.managedBy(), caller);
            return config.updateAuth(config.auth().upsertClient(name, client.withManagedBy(null)));
        });
    }

    /// Writes `client`. Refused when the client is managed by someone other than `caller`.
    private DynamicConfig updateClient(DynamicConfig config, KawaPrincipal caller, String name, ClientConfig client) {
        requireClientOwner(config, name, caller);
        return config.updateAuth(config.auth().upsertClient(name, client));
    }

    private static void requireClientOwner(DynamicConfig config, String name, KawaPrincipal caller) {
        ClientConfig existing = config.auth().clients().get(name);
        if (existing != null) {
            Ownership.requireOwner(KIND, name, existing.managedBy(), caller);
        }
    }
}
