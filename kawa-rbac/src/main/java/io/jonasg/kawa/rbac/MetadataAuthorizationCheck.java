package io.jonasg.kawa.rbac;

import io.jonasg.kawa.core.GatewayContext;
import io.jonasg.kawa.core.ShortCircuitResult;
import io.jonasg.kawa.core.cluster.MetadataCache;
import io.jonasg.kawa.virtualtopic.VirtualTopicManager;
import io.jonasg.kawa.virtualtopic.VirtualTopicState;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.resource.ResourceType;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;

/// Gates Metadata visibility on TOPIC DESCRIBE, matching real Kafka: a topic the principal
/// can't describe behaves as if it doesn't exist (UNKNOWN_TOPIC_OR_PARTITION), never
/// TOPIC_AUTHORIZATION_FAILED - unauthorized clients shouldn't be able to learn a topic exists.
///
/// A lookup by topic id (v12) is checked on the name the client knows the id by. A virtual topic's id is checked
/// on the virtual name before the request is sent, and left out of it when denied. Any other id is the broker's:
/// it is forwarded, and the name in the response is checked, that name only: access to a virtual topic on it does
/// not count. The entry of a denied physical topic stays when the broker was asked for it on behalf of an allowed
/// virtual topic id, with the physical name hidden.
///
/// An id the principal may not describe is answered exactly like one the broker does not know: UNKNOWN_TOPIC_ID,
/// no name, no partitions. The request is forwarded even when every id turns out to be denied, so the rest of
/// the response (the brokers) matches too. All such entries, real and denied, lead the response in the order the
/// request asked for their ids, so their position gives nothing away.
///
/// Two request shapes for names:
/// - Specific topics asked for (`data.topics() != null`): denied names are stripped before
///   forwarding (avoids the broker auto-creating a topic the client has no rights to even
///   reference, if allowAutoTopicCreation is set) and a synthesized UNKNOWN_TOPIC_OR_PARTITION
///   entry is merged into the response for each, marked so the transform keeps its name.
/// - List-all (`data.topics() == null`): nothing to strip, forwarded unchanged. Filtering
///   happens entirely on the response: each returned (physical) topic is checked under its own
///   name and under each of its virtual names (via VirtualTopicManager). This runs before the
///   virtual-topic transform names the entries, which lists only what was not denied here.
public final class MetadataAuthorizationCheck implements AuthorizationCheck<MetadataRequestData, MetadataResponseData> {

    private final RbacAuthorizer authorizer;
    private final VirtualTopicManager virtualTopics;

    private final MetadataCache cluster;

    /// A check that knows no topic ids, so no virtual topic can be looked up by its id.
    public MetadataAuthorizationCheck(RbacAuthorizer authorizer, VirtualTopicManager virtualTopics) {
        this(authorizer, virtualTopics, new MetadataCache());
    }

    /// @param cluster resolves the id of the physical topic behind a virtual topic id
    public MetadataAuthorizationCheck(RbacAuthorizer authorizer, VirtualTopicManager virtualTopics, MetadataCache cluster) {
        this.authorizer = authorizer;
        this.virtualTopics = virtualTopics;
        this.cluster = cluster;
    }

    @Override
    public short apiKey() {
        return ApiKeys.METADATA.id;
    }

    @Override
    public void onRequest(GatewayContext context, short apiVersion, MetadataRequestData data) {
        String principal = context.principal();
        if (principal == null) {
            context.shortCircuit(new ShortCircuitResult(apiKey(), apiVersion, new MetadataResponseData()));
            return;
        }
        if (data == null || data.topics() == null) {
            // List-all, or undecoded: nothing to check against a name yet, filtering happens
            // on the response.
            return;
        }
        var virtualTopicState = VirtualTopicState.from(context);
        var denied = new ArrayList<MetadataRequestData.MetadataRequestTopic>();
        var deniedVirtualIds = new ArrayList<MetadataRequestData.MetadataRequestTopic>();
        for (MetadataRequestData.MetadataRequestTopic topic : data.topics()) {
            if (hasId(topic)) {
                // Before v12 the broker rejects ids, and a response entry cannot be without a name.
                if (apiVersion >= 12) {
                    Uuid id = topic.topicId();
                    virtualTopicState.askTopicId(id);
                    var virtual = virtualTopicState.virtualTopicWithId(id, () -> virtualTopics.findById(id, cluster));
                    if (virtual.isPresent() && !mayDescribe(principal, virtual.get().name())) {
                        deniedVirtualIds.add(topic);
                        state(context).recordDeniedId(id);
                    }
                }
            } else if (topic.name() != null && !mayDescribe(principal, topic.name())) {
                denied.add(topic);
            }
        }
        for (MetadataRequestData.MetadataRequestTopic topic : denied) {
            data.topics().remove(topic);
            state(context).recordDenied(topic.name());
        }
        data.topics().removeAll(deniedVirtualIds);
        // The broker ignores the names of a request with ids. Without any id left it would answer them after all.
        if (!deniedVirtualIds.isEmpty() && data.topics().stream().noneMatch(MetadataAuthorizationCheck::hasId)) {
            data.topics().clear();
        }
        // Same guard as Produce/Fetch: only short-circuit if something was actually denied. Never for ids, see above.
        if (virtualTopicState.askedTopicIds().isEmpty() && !denied.isEmpty() && data.topics().isEmpty()) {
            context.shortCircuit(new ShortCircuitResult(apiKey(), apiVersion,
                    metadataDenialResponse(state(context).deniedTopics())));
        }
    }

    private static boolean hasId(MetadataRequestData.MetadataRequestTopic topic) {
        return !Uuid.ZERO_UUID.equals(topic.topicId());
    }

    private boolean mayDescribe(String principal, String topic) {
        return authorizer.isAuthorized(principal, ResourceType.TOPIC, topic, AclOperation.DESCRIBE);
    }

    @Override
    public void onResponse(GatewayContext context, MetadataResponseData data) {
        String principal = context.principal();
        if (principal == null) {
            return; // request-side already denied; nothing more to do
        }
        MetadataAuthState state = context.state(MetadataAuthState.class);
        var virtualTopicState = VirtualTopicState.from(context);
        var askedIds = virtualTopicState.askedTopicIds();
        var unknownIds = new HashSet<Uuid>();
        if (state != null) {
            unknownIds.addAll(state.deniedIds());
        }
        // List-all filtering first: a physical topic is listed under its own name when the principal may
        // describe that name, and under each virtual topic it may describe. This runs BEFORE
        // VirtualTopicInterceptor.onResponse renames anything, so the broker's entries still carry
        // physical names. The entry is removed when the principal may describe none of its names;
        // otherwise the names it may not describe are hidden so the transform leaves them out.
        // This must run BEFORE appending the synthesized denial entries below - those carry
        // UNKNOWN_TOPIC_OR_PARTITION and a name the principal is by definition denied DESCRIBE on,
        // so removeIf would immediately delete them again.
        Iterator<MetadataResponseData.MetadataResponseTopic> topics = data.topics().iterator();
        while (topics.hasNext()) {
            MetadataResponseData.MetadataResponseTopic topic = topics.next();
            if (topic.errorCode() == Errors.UNKNOWN_TOPIC_ID.code() && askedIds.contains(topic.topicId())) {
                unknownIds.add(topic.topicId());
                topics.remove();
                continue;
            }
            String physical = topic.name();
            if (physical == null || physical.isEmpty()) {
                continue;
            }
            if (!askedIds.isEmpty()) {
                // A lookup by id: only the physical name counts for a physical topic.
                if (!mayDescribe(principal, physical)) {
                    if (askedIds.contains(topic.topicId())) {
                        unknownIds.add(topic.topicId());
                    }
                    if (virtualTopicState.isTranslatedTo(topic.topicId())) {
                        virtualTopicState.hide(physical);
                    } else {
                        topics.remove();
                    }
                }
                continue;
            }
            List<String> names = new ArrayList<>(virtualTopics.hasVirtualTopic(physical)
                    ? virtualTopics.toVirtual(physical) : List.of());
            names.add(physical);
            List<String> denied = names.stream()
                    .filter(name -> !mayDescribe(principal, name))
                    .toList();
            if (denied.size() == names.size()) {
                topics.remove();
            } else {
                denied.forEach(virtualTopicState::hide);
            }
        }
        virtualTopicState.answerAsUnknown(data, unknownIds);
        // Then append the synthesized denial entries for the specific-topics case.
        if (state != null && !state.deniedTopics().isEmpty()) {
            for (String name : state.deniedTopics()) {
                var denial = new MetadataResponseData.MetadataResponseTopic()
                        .setName(name)
                        .setErrorCode(Errors.UNKNOWN_TOPIC_OR_PARTITION.code());
                // The client named this topic: the transform must answer under that name, not rename it.
                virtualTopicState.keepName(denial);
                data.topics().add(denial);
            }
        }
    }

    private static MetadataAuthState state(GatewayContext context) {
        MetadataAuthState state = context.state(MetadataAuthState.class);
        if (state == null) {
            state = new MetadataAuthState();
            context.state(MetadataAuthState.class, state);
        }
        return state;
    }

    private static MetadataResponseData metadataDenialResponse(List<String> deniedTopics) {
        var response = new MetadataResponseData();
        for (String name : deniedTopics) {
            response.topics().add(new MetadataResponseData.MetadataResponseTopic()
                    .setName(name)
                    .setErrorCode(Errors.UNKNOWN_TOPIC_OR_PARTITION.code()));
        }
        return response;
    }
}
