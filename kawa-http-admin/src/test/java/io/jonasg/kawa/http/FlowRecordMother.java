package io.jonasg.kawa.http;

import io.jonasg.kawa.config.DynamicConfig;
import io.jonasg.kawa.config.ModuleConfig;
import io.jonasg.kawa.config.ModuleId;
import io.jonasg.kawa.dataflows.FlowGraphStore;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.stream.Collectors;

/// Puts flows topic records (DESIGN.md §7) into a [FlowGraphStore], for the virtual cluster `default`. An edge is first
/// seen a day and last seen a minute before [AdminHttpSliceTestBase#FLOWS_NOW]; each application has the client id
/// `<app>-1`, and an unidentified one (`app` is `null`) `rdkafka`.
public final class FlowRecordMother {

    public static final Instant FIRST_SEEN = AdminHttpSliceTestBase.FLOWS_NOW.minus(Duration.ofDays(1));
    public static final Instant LAST_SEEN = AdminHttpSliceTestBase.FLOWS_NOW.minus(Duration.ofMinutes(1));

    private final FlowGraphStore store;

    public FlowRecordMother(FlowGraphStore store) {
        this.store = store;
    }

    /// A config with the data-flows module switched on, which is off by default.
    public static DynamicConfig dataFlowsOn() {
        return DynamicConfig.empty().upsertModule(new ModuleConfig(ModuleId.DATA_FLOWS, true));
    }

    public void writes(String principal, @Nullable String app, String topic) {
        edge(identity("writes", principal, app, topic, null, null), topic, null, clientId(app), LAST_SEEN);
    }

    public void writes(String principal, @Nullable String app, String topic, Instant lastSeen) {
        edge(identity("writes", principal, app, topic, null, null), topic, null, clientId(app), lastSeen);
    }

    public void writes(String principal, String app, String topic, List<String> clientIds) {
        edge(identity("writes", principal, app, topic, null, null), topic, null, clientIds, LAST_SEEN);
    }

    public void writes(String principal, String app, String topic, List<String> clientIds, Instant lastSeen) {
        edge(identity("writes", principal, app, topic, null, null), topic, null, clientIds, lastSeen);
    }

    /// An edge of another virtual cluster than `default`.
    public void writesIn(String cluster, String principal, String app, String topic) {
        edge(identity("writes", principal, app, topic, null, null).replace("\"vc\":\"default\"", "\"vc\":\"" + cluster + "\""),
                topic, null, clientId(app), LAST_SEEN);
    }

    public void writesVirtual(String principal, String app, String topic, String physical) {
        edge(identity("writes", principal, app, topic, null, null), physical, null, clientId(app), LAST_SEEN);
    }

    public void reads(String principal, @Nullable String app, String topic, @Nullable String group) {
        edge(identity("reads", principal, app, topic, null, group), topic, null, clientId(app), LAST_SEEN);
    }

    public void readsBy(String principal, String app, String topic, List<String> clientIds) {
        edge(identity("reads", principal, app, topic, null, null), topic, null, clientIds, LAST_SEEN);
    }

    public void readsVirtual(String principal, String app, String topic, String physical) {
        edge(identity("reads", principal, app, topic, null, null), physical, null, clientId(app), LAST_SEEN);
    }

    public void transaction(String principal, String app, String topic, String to) {
        edge(identity("lineage", principal, app, topic, to, null), topic, "transaction", clientId(app), LAST_SEEN);
    }

    private void edge(String identity, String physical, @Nullable String basis, List<String> clientIds, Instant lastSeen) {
        var ids = clientIds.stream().map(id -> "\"" + id + "\"").collect(Collectors.joining(",", "[", "]"));
        store.accept("{\"t\":\"edge\"," + identity + "}",
                "{\"firstSeen\":\"" + FIRST_SEEN + "\",\"lastSeen\":\"" + lastSeen + "\",\"physical\":\"" + physical + "\""
                        + optional("basis", basis) + ",\"clientIds\":" + ids + ",\"hosts\":1,\"v\":1}");
    }

    private static List<String> clientId(@Nullable String app) {
        return List.of(app == null ? "rdkafka" : app + "-1");
    }

    private static String identity(String kind, String principal, @Nullable String app, String topic, @Nullable String to,
                                   @Nullable String group) {
        return "\"vc\":\"default\",\"kind\":\"" + kind + "\",\"principal\":\"" + principal + "\""
                + optional("app", app) + ",\"topic\":\"" + topic + "\"" + optional("to", to) + optional("group", group);
    }

    private static String optional(String field, @Nullable String value) {
        return value == null ? "" : ",\"" + field + "\":\"" + value + "\"";
    }
}
