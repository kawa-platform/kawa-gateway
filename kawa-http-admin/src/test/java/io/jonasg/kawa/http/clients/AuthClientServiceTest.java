package io.jonasg.kawa.http.clients;

import io.jonasg.kawa.plugin.auth.KawaPrincipal;
import io.jonasg.kawa.config.ClientConfig;
import io.jonasg.kawa.config.DynamicConfig;
import io.jonasg.kawa.config.GroupConfig;
import io.jonasg.kawa.http.FakeDynamicConfigRepository;
import io.jonasg.kawa.http.configchange.Consistency;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class AuthClientServiceTest {

    private static final KawaPrincipal ADMIN = new KawaPrincipal("admin");

    private final FakeDynamicConfigRepository repository = new FakeDynamicConfigRepository(DynamicConfig.empty());
    private final AuthClientService service = new AuthClientService(repository);

    @Test
    void listsClients() {
        // given
        repository.update(base -> base.updateAuth(base.auth().upsertClient(
                "alice", ClientConfig.fromPlaintext("PLAIN", "secret"))));

        // when
        var result = service.listClients();

        // then
        assertThat(result).containsKey("alice");
    }

    @Test
    void deletesClientAndRemovesFromGroups() {
        // given
        repository.update(base -> base
                .updateAuth(base.auth().upsertClient("alice", ClientConfig.fromPlaintext("PLAIN", "secret")))
                .updateRbac(base.rbac().upsertGroup("producers", new GroupConfig(List.of("alice"), List.of()))));

        // when
        service.deleteClient(ADMIN, "alice", Consistency.PERSISTED);

        // then
        assertThat(repository.getActiveConfig().auth().clients()).isEmpty();
        assertThat(repository.getActiveConfig().rbac().groups().get("producers").clients()).isEmpty();
    }
}
