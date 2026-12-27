package io.jonasg.kawa.dataflows;

import org.jspecify.annotations.Nullable;

import java.util.Set;

/// What a group request says about the group of a client, kept on the request until a successful response confirms
/// it. The topic names are the client's own.
///
/// @param committed  topics the group committed or asked offsets of, added to those already known
/// @param subscribed the topics the group subscribes to, or `null` when the request leaves them as they were
/// @param regex      whether the group subscribes by regular expression, or `null` when the request does not say
record GroupUpdate(Connection client, String group, Set<String> committed, @Nullable Set<String> subscribed,
                   @Nullable Boolean regex) {

    /// An update that only says the client is in the group.
    static GroupUpdate membership(Connection client, String group) {
        return new GroupUpdate(client, group, Set.of(), null, null);
    }
}
