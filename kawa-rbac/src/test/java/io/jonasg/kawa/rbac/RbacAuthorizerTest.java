package io.jonasg.kawa.rbac;

import io.jonasg.kawa.config.AclConfig;
import io.jonasg.kawa.config.GroupConfig;
import io.jonasg.kawa.config.RbacConfig;
import io.jonasg.kawa.config.ResourceConfig;
import io.jonasg.kawa.config.RoleConfig;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourceType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RbacAuthorizerTest {

    private static AclConfig acl(ResourceType type, String pattern, PatternType patternType,
                                 AclOperation operation, AclPermissionType permission) {
        return new AclConfig(new ResourceConfig(type, pattern, patternType), operation, permission);
    }

    private static RbacAuthorizer authorizer(RoleConfig... roles) {
        Map<String, RoleConfig> roleMap = new java.util.HashMap<>();
        List<String> roleNames = new java.util.ArrayList<>();
        for (int i = 0; i < roles.length; i++) {
            String name = "role" + i;
            roleMap.put(name, roles[i]);
            roleNames.add(name);
        }
        return new RbacAuthorizer(new RbacConfig(roleMap, Map.of(
                "team", new GroupConfig(List.of("alice"), roleNames))));
    }

    private static final String RESOURCE = "res";

    private static AclConfig on(ResourceType type, AclOperation operation, AclPermissionType permission) {
        String pattern = type == ResourceType.CLUSTER ? null : RESOURCE;
        return acl(type, pattern, PatternType.LITERAL, operation, permission);
    }

    private static boolean check(RbacAuthorizer authorizer, ResourceType type, AclOperation operation) {
        return authorizer.isAuthorized("alice", type, RESOURCE, operation);
    }

    private static RbacAuthorizer authorizerWith(AclConfig... acls) {
        return authorizer(new RoleConfig(List.of(acls)));
    }

    @Test
    void deniesByDefaultWhenNothingMatches() {
        // given
        var authorizer = authorizer(new RoleConfig(List.of(
                acl(ResourceType.TOPIC, "orders", PatternType.LITERAL, AclOperation.READ, AclPermissionType.ALLOW))));

        // when / then
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "other", AclOperation.READ)).isFalse();
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders", AclOperation.WRITE)).isFalse();
        assertThat(authorizer.isAuthorized("bob", ResourceType.TOPIC, "orders", AclOperation.READ)).isFalse();
    }

    @Test
    void allowsOnExactLiteralMatch() {
        // given
        var authorizer = authorizer(new RoleConfig(List.of(
                acl(ResourceType.TOPIC, "orders", PatternType.LITERAL, AclOperation.READ, AclPermissionType.ALLOW))));

        // when / then
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders", AclOperation.READ)).isTrue();
    }

    @Test
    void allowsOnPrefixedMatch() {
        // given
        var authorizer = authorizer(new RoleConfig(List.of(
                acl(ResourceType.TOPIC, "orders.", PatternType.PREFIXED, AclOperation.READ, AclPermissionType.ALLOW))));

        // when / then
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders.eu", AclOperation.READ)).isTrue();
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders", AclOperation.READ)).isFalse();
    }

    @Test
    void emptyPrefixedPatternMatchesAnyResourceOfThatType() {
        // given
        var authorizer = authorizer(new RoleConfig(List.of(
                acl(ResourceType.TOPIC, "", PatternType.PREFIXED, AclOperation.ALL, AclPermissionType.ALLOW),
                acl(ResourceType.GROUP, "", PatternType.PREFIXED, AclOperation.ALL, AclPermissionType.ALLOW))));

        // when / then
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "any-topic", AclOperation.WRITE)).isTrue();
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "another", AclOperation.READ)).isTrue();
        assertThat(authorizer.isAuthorized("alice", ResourceType.GROUP, "any-group", AclOperation.READ)).isTrue();
    }

    @Test
    void allOperationMatchesAnyOperation() {
        // given
        var authorizer = authorizer(new RoleConfig(List.of(
                acl(ResourceType.TOPIC, "orders", PatternType.LITERAL, AclOperation.ALL, AclPermissionType.ALLOW))));

        // when / then
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders", AclOperation.READ)).isTrue();
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders", AclOperation.WRITE)).isTrue();
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders", AclOperation.DELETE)).isTrue();
    }

    @Test
    void denyWinsOverAllow() {
        // given
        var authorizer = authorizer(
                new RoleConfig(List.of(
                        acl(ResourceType.TOPIC, "orders", PatternType.LITERAL, AclOperation.READ, AclPermissionType.ALLOW))),
                new RoleConfig(List.of(
                        acl(ResourceType.TOPIC, "orders", PatternType.LITERAL, AclOperation.READ, AclPermissionType.DENY))));

        // when / then
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders", AclOperation.READ)).isFalse();
    }

    @Test
    void allOperationDenyDeniesEveryOperation() {
        // given
        var authorizer = authorizer(new RoleConfig(List.of(
                acl(ResourceType.TOPIC, "orders", PatternType.LITERAL, AclOperation.ALL, AclPermissionType.DENY))));

        // when / then
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders", AclOperation.READ)).isFalse();
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders", AclOperation.WRITE)).isFalse();
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders", AclOperation.DELETE)).isFalse();
    }

    @Test
    void clusterMatchesRegardlessOfResourceName() {
        // given
        var authorizer = authorizer(new RoleConfig(List.of(
                acl(ResourceType.CLUSTER, null, PatternType.LITERAL, AclOperation.CREATE, AclPermissionType.ALLOW))));

        // when / then
        assertThat(authorizer.isAuthorized("alice", ResourceType.CLUSTER, "kafka-cluster", AclOperation.CREATE)).isTrue();
        assertThat(authorizer.isAuthorized("alice", ResourceType.CLUSTER, "anything", AclOperation.CREATE)).isTrue();
    }

    @Test
    void userInMultipleGroupsGetsUnionOfRoles() {
        // given
        var reader = new RoleConfig(List.of(
                acl(ResourceType.TOPIC, "orders", PatternType.LITERAL, AclOperation.READ, AclPermissionType.ALLOW)));
        var writer = new RoleConfig(List.of(
                acl(ResourceType.TOPIC, "orders", PatternType.LITERAL, AclOperation.WRITE, AclPermissionType.ALLOW)));
        var authorizer = new RbacAuthorizer(new RbacConfig(
                Map.of("reader", reader, "writer", writer),
                Map.of(
                        "readers", new GroupConfig(List.of("alice"), List.of("reader")),
                        "writers", new GroupConfig(List.of("alice"), List.of("writer")))));

        // when / then
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders", AclOperation.READ)).isTrue();
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders", AclOperation.WRITE)).isTrue();
    }

    @Test
    void unknownRoleReferenceFailsAtConstruction() {
        // given
        var config = new RbacConfig(Map.of(), Map.of(
                "team", new GroupConfig(List.of("alice"), List.of("missing-role"))));

        // when / then
        assertThatThrownBy(() -> new RbacAuthorizer(config))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("missing-role");
    }

    @Test
    void reloadReplacesAcls() {
        // given
        var authorizer = authorizer(new RoleConfig(List.of(
                acl(ResourceType.TOPIC, "orders", PatternType.LITERAL, AclOperation.READ, AclPermissionType.ALLOW))));
        var replacement = new RbacConfig(
                Map.of("writer", new RoleConfig(List.of(
                        acl(ResourceType.TOPIC, "orders", PatternType.LITERAL, AclOperation.WRITE, AclPermissionType.ALLOW)))),
                Map.of("team", new GroupConfig(List.of("alice"), List.of("writer"))));

        // when
        authorizer.reload(replacement);

        // then
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders", AclOperation.READ)).isFalse();
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders", AclOperation.WRITE)).isTrue();
    }

    @Test
    void reloadWithEmptyConfigDeniesEverything() {
        // given
        var authorizer = authorizer(new RoleConfig(List.of(
                acl(ResourceType.TOPIC, "orders", PatternType.LITERAL, AclOperation.READ, AclPermissionType.ALLOW))));

        // when
        authorizer.reload(new RbacConfig(Map.of(), Map.of()));

        // then
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders", AclOperation.READ)).isFalse();
    }

    @Test
    void failedReloadKeepsPreviousAcls() {
        // given
        var authorizer = authorizer(new RoleConfig(List.of(
                acl(ResourceType.TOPIC, "orders", PatternType.LITERAL, AclOperation.READ, AclPermissionType.ALLOW))));
        var broken = new RbacConfig(Map.of(), Map.of(
                "team", new GroupConfig(List.of("alice"), List.of("missing-role"))));

        // when / then
        assertThatThrownBy(() -> authorizer.reload(broken))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("missing-role");
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders", AclOperation.READ)).isTrue();
    }

    @ParameterizedTest
    @CsvSource({
            "TOPIC,READ", "TOPIC,WRITE", "TOPIC,DELETE", "TOPIC,ALTER",
            "GROUP,READ", "GROUP,WRITE", "GROUP,DELETE", "GROUP,ALTER",
            "CLUSTER,READ", "CLUSTER,WRITE", "CLUSTER,DELETE", "CLUSTER,ALTER",
            "TRANSACTIONAL_ID,READ", "TRANSACTIONAL_ID,WRITE", "TRANSACTIONAL_ID,DELETE", "TRANSACTIONAL_ID,ALTER"})
    void allowOnReadWriteDeleteOrAlterImpliesDescribe(ResourceType type, AclOperation granted) {
        // given
        var authorizer = authorizerWith(on(type, granted, AclPermissionType.ALLOW));

        // when / then
        assertThat(check(authorizer, type, AclOperation.DESCRIBE)).isTrue();
    }

    @ParameterizedTest
    @EnumSource(value = ResourceType.class, names = {"TOPIC", "GROUP", "CLUSTER", "TRANSACTIONAL_ID"})
    void allowOnAlterConfigsImpliesDescribeConfigs(ResourceType type) {
        // given
        var authorizer = authorizerWith(on(type, AclOperation.ALTER_CONFIGS, AclPermissionType.ALLOW));

        // when / then
        assertThat(check(authorizer, type, AclOperation.DESCRIBE_CONFIGS)).isTrue();
    }

    @ParameterizedTest
    @EnumSource(value = ResourceType.class, names = {"TOPIC", "GROUP", "CLUSTER", "TRANSACTIONAL_ID"})
    void denyDescribeOverridesDescribeImpliedByRead(ResourceType type) {
        // given
        var authorizer = authorizerWith(
                on(type, AclOperation.READ, AclPermissionType.ALLOW),
                on(type, AclOperation.DESCRIBE, AclPermissionType.DENY));

        // when / then
        assertThat(check(authorizer, type, AclOperation.DESCRIBE)).isFalse();
        assertThat(check(authorizer, type, AclOperation.READ)).isTrue();
    }

    @ParameterizedTest
    @EnumSource(value = ResourceType.class, names = {"TOPIC", "GROUP", "CLUSTER", "TRANSACTIONAL_ID"})
    void denyDescribeConfigsOverridesImpliedByAlterConfigs(ResourceType type) {
        // given
        var authorizer = authorizerWith(
                on(type, AclOperation.ALTER_CONFIGS, AclPermissionType.ALLOW),
                on(type, AclOperation.DESCRIBE_CONFIGS, AclPermissionType.DENY));

        // when / then
        assertThat(check(authorizer, type, AclOperation.DESCRIBE_CONFIGS)).isFalse();
    }

    @ParameterizedTest
    @EnumSource(value = ResourceType.class, names = {"TOPIC", "GROUP", "CLUSTER", "TRANSACTIONAL_ID"})
    void denyReadDoesNotDenyExplicitlyAllowedDescribe(ResourceType type) {
        // given
        var authorizer = authorizerWith(
                on(type, AclOperation.DESCRIBE, AclPermissionType.ALLOW),
                on(type, AclOperation.READ, AclPermissionType.DENY));

        // when / then
        assertThat(check(authorizer, type, AclOperation.DESCRIBE)).isTrue();
        assertThat(check(authorizer, type, AclOperation.READ)).isFalse();
    }

    @ParameterizedTest
    @EnumSource(value = ResourceType.class, names = {"TOPIC", "GROUP", "CLUSTER", "TRANSACTIONAL_ID"})
    void denyReadAloneDoesNotAuthorizeDescribe(ResourceType type) {
        // given
        var authorizer = authorizerWith(on(type, AclOperation.READ, AclPermissionType.DENY));

        // when / then
        assertThat(check(authorizer, type, AclOperation.DESCRIBE)).isFalse();
    }

    @ParameterizedTest
    @EnumSource(value = ResourceType.class, names = {"TOPIC", "GROUP", "CLUSTER", "TRANSACTIONAL_ID"})
    void allowDescribeDoesNotAuthorizeRead(ResourceType type) {
        // given
        var authorizer = authorizerWith(on(type, AclOperation.DESCRIBE, AclPermissionType.ALLOW));

        // when / then
        assertThat(check(authorizer, type, AclOperation.READ)).isFalse();
        assertThat(check(authorizer, type, AclOperation.WRITE)).isFalse();
    }

    @ParameterizedTest
    @EnumSource(value = ResourceType.class, names = {"TOPIC", "GROUP", "CLUSTER", "TRANSACTIONAL_ID"})
    void allowCreateDoesNotAuthorizeDescribe(ResourceType type) {
        // given
        var authorizer = authorizerWith(on(type, AclOperation.CREATE, AclPermissionType.ALLOW));

        // when / then
        assertThat(check(authorizer, type, AclOperation.DESCRIBE)).isFalse();
    }

    @ParameterizedTest
    @EnumSource(value = ResourceType.class, names = {"TOPIC", "GROUP", "CLUSTER", "TRANSACTIONAL_ID"})
    void allowAlterConfigsDoesNotAuthorizeDescribeOrAlter(ResourceType type) {
        // given
        var authorizer = authorizerWith(on(type, AclOperation.ALTER_CONFIGS, AclPermissionType.ALLOW));

        // when / then
        assertThat(check(authorizer, type, AclOperation.DESCRIBE)).isFalse();
        assertThat(check(authorizer, type, AclOperation.ALTER)).isFalse();
    }

    @Test
    void impliedDescribeDoesNotCrossResources() {
        // given
        var authorizer = authorizer(new RoleConfig(List.of(
                acl(ResourceType.TOPIC, "orders", PatternType.LITERAL, AclOperation.READ, AclPermissionType.ALLOW))));

        // when / then
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders", AclOperation.DESCRIBE)).isTrue();
        assertThat(authorizer.isAuthorized("alice", ResourceType.TOPIC, "other", AclOperation.DESCRIBE)).isFalse();
        assertThat(authorizer.isAuthorized("alice", ResourceType.GROUP, "orders", AclOperation.DESCRIBE)).isFalse();
    }

    @Test
    void reloadIsSafeDuringConcurrentReads() throws Exception {
        // given
        var authorizer = authorizer(new RoleConfig(List.of(
                acl(ResourceType.TOPIC, "orders", PatternType.LITERAL, AclOperation.READ, AclPermissionType.ALLOW))));
        var first = new RbacConfig(
                Map.of("reader", new RoleConfig(List.of(
                        acl(ResourceType.TOPIC, "orders", PatternType.LITERAL, AclOperation.READ, AclPermissionType.ALLOW)))),
                Map.of("team", new GroupConfig(List.of("alice"), List.of("reader"))));
        var second = new RbacConfig(
                Map.of("writer", new RoleConfig(List.of(
                        acl(ResourceType.TOPIC, "orders", PatternType.LITERAL, AclOperation.WRITE, AclPermissionType.ALLOW)))),
                Map.of("team", new GroupConfig(List.of("alice"), List.of("writer"))));
        var failure = new AtomicReference<Throwable>();

        // when
        var writer = new Thread(() -> {
            for (int i = 0; i < 10_000; i++) {
                authorizer.reload(i % 2 == 0 ? first : second);
            }
        });
        var reader = new Thread(() -> {
            try {
                for (int i = 0; i < 10_000; i++) {
                    authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders", AclOperation.READ);
                    authorizer.isAuthorized("alice", ResourceType.TOPIC, "orders", AclOperation.WRITE);
                    authorizer.isAuthorized("bob", ResourceType.TOPIC, "orders", AclOperation.READ);
                }
            } catch (Throwable t) {
                failure.set(t);
            }
        });
        writer.start();
        reader.start();
        writer.join();
        reader.join();

        // then
        assertThat(failure).hasValue(null);
    }
}
