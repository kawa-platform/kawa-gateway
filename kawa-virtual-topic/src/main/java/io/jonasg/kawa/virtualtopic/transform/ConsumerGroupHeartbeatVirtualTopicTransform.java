package io.jonasg.kawa.virtualtopic.transform;

import io.jonasg.kawa.core.GatewayContext;
import io.jonasg.kawa.core.ShortCircuitResult;
import io.jonasg.kawa.core.cluster.MetadataCache;
import io.jonasg.kawa.core.cluster.MetadataRefresher;
import io.jonasg.kawa.virtualtopic.ConsumerGroupMemberRegistry;
import io.jonasg.kawa.virtualtopic.VirtualTopicManager;
import io.jonasg.kawa.virtualtopic.VirtualTopicState;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatRequestData;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/// Translates ConsumerGroupHeartbeat (KIP-848): the broker knows neither virtual names nor virtual topic ids. It
/// renames the subscribed topics, and maps the ids of the owned partitions and of the assignment.
///
/// Once a member's subscription was renamed, every heartbeat forwarded for it carries the subscription as the current
/// configuration translates it. The broker ignores an unchanged one, and so follows virtual topics that are added,
/// repointed or removed while the member is active.
///
/// Two situations need the member to send all of its fields again, which it does without giving up its partitions
/// after `COORDINATOR_NOT_AVAILABLE`, and the broker then repeats its assignment: a heartbeat of a member the
/// [ConsumerGroupMemberRegistry] does not know (or knows only an outdated state of), and the heartbeat after an assignment naming a topic the metadata
/// does not know yet.
///
/// A subscription by a regular expression that the broker matches (`subscribedTopicRegex`) is refused: the broker
/// would match physical names, and the client would read them without the filters of the virtual topics on them. This
/// holds without configured virtual topics too.
public final class ConsumerGroupHeartbeatVirtualTopicTransform
        implements VirtualTopicTransform<ConsumerGroupHeartbeatRequestData, ConsumerGroupHeartbeatResponseData> {

    private static final Logger log = LoggerFactory.getLogger(ConsumerGroupHeartbeatVirtualTopicTransform.class);
    private static final int RETRY_HEARTBEAT_INTERVAL_MS = 500;

    private final VirtualTopicManager virtualTopics;
    private final ConsumerGroupMemberRegistry members;
    private final MetadataCache cluster;
    private final MetadataRefresher refresher;

    public ConsumerGroupHeartbeatVirtualTopicTransform(
            VirtualTopicManager virtualTopics,
            ConsumerGroupMemberRegistry members,
            MetadataCache cluster,
            MetadataRefresher refresher
    ) {
        this.virtualTopics = virtualTopics;
        this.members = members;
        this.cluster = cluster;
        this.refresher = refresher;
    }

    /// What the response needs from its request.
    ///
    /// @param member            `null` when the member left
    /// @param virtualByPhysical the virtual topic the member subscribes to, per physical topic
    private record Heartbeat(String groupId, String memberId, ConsumerGroupMemberRegistry.Member member,
                             Map<String, String> virtualByPhysical) {
    }

    @Override
    public short apiKey() {
        return 68;
    }

    @Override
    public void onRequest(
            GatewayContext context,
            ConsumerGroupHeartbeatRequestData data
    ) {
        boolean leaving = data.memberEpoch() < 0;
        // An empty regex only clears one.
        if (!leaving && data.subscribedTopicRegex() != null && !data.subscribedTopicRegex().isEmpty()) {
            log.info("Refused consumer group '{}' subscribing by a regular expression matched by the broker", data.groupId());
            refuse(context, Errors.INVALID_REQUEST, "pattern subscriptions matched by the broker are not supported;"
                    + " subscribe by topic name or with a java.util.regex.Pattern");
            return;
        }
        var key = new ConsumerGroupMemberRegistry.Key(data.groupId(), data.memberId());
        boolean joining = data.memberEpoch() == 0;
        boolean subscribes = data.subscribedTopicNames() != null || data.subscribedTopicRegex() != null;
        var member = joining ? null : members.find(key);
        if (member != null && !leaving && !subscribes && member.outdatedAt(data.memberEpoch())) {
            member = null;
        }
        if (member == null && !leaving) {
            if (!joining && !subscribes) {
                if (virtualTopics.size() > 0) {
                    refuse(context, Errors.COORDINATOR_NOT_AVAILABLE, "the gateway needs the member's subscription again");
                }
                return;
            }
            member = new ConsumerGroupMemberRegistry.Member();
        }
        translateOwned(data, member);
        if (leaving) {
            members.remove(key);
        }
        List<String> subscribed = data.subscribedTopicNames() != null
                ? data.subscribedTopicNames()
                : member == null ? List.of() : member.subscribedTopics();

        Map<String, Set<String>> byPhysical = subscribed.stream().collect(Collectors.groupingBy(
                virtualTopics::toPhysical, LinkedHashMap::new, Collectors.toCollection(LinkedHashSet::new)));
        for (var entry : byPhysical.entrySet()) {
            if (!leaving && entry.getValue().size() > 1) {
                String names = entry.getValue().stream().map(name -> "'" + name + "'").collect(Collectors.joining(" and "));
                log.info("Refused consumer group '{}' subscribing to {}, which are the same physical topic '{}'",
                        data.groupId(), names, entry.getKey());
                refuse(context, Errors.INVALID_REQUEST, "topics " + names + " are the same physical topic; subscribe to only one of them");
                return;
            }
        }

        Map<String, String> virtualByPhysical = new LinkedHashMap<>();
        boolean renames = false;
        for (String name : subscribed) {
            String physical = virtualTopics.toPhysical(name);
            renames |= !physical.equals(name);
            if (virtualTopics.virtualTopic(name).isPresent()) {
                virtualByPhysical.put(physical, name);
            }
        }
        boolean renamed = renames || member != null && member.renamed();
        if (renamed && (member != null || data.subscribedTopicNames() != null)) {
            data.setSubscribedTopicNames(new ArrayList<>(byPhysical.keySet()));
        }
        if (leaving) {
            return;
        }
        member.subscribedTopics(subscribed);
        if (renames) {
            member.markRenamed();
        }
        // A member without an id (ConsumerGroupHeartbeat v0) gets one from the broker: remembered with the response.
        if (!data.memberId().isEmpty()) {
            members.put(key, member);
        }
        context.state(Heartbeat.class, new Heartbeat(data.groupId(), data.memberId(), member, virtualByPhysical));
    }

    @Override
    public void onResponse(
            GatewayContext context,
            ConsumerGroupHeartbeatResponseData data
    ) {
        Heartbeat heartbeat = context.state(Heartbeat.class);
        if (heartbeat == null || data.errorCode() != Errors.NONE.code()) {
            return;
        }
        String memberId = heartbeat.memberId();
        if (memberId.isEmpty() && data.memberId() != null) {
            memberId = data.memberId();
            members.put(new ConsumerGroupMemberRegistry.Key(heartbeat.groupId(), memberId), heartbeat.member());
        }
        heartbeat.member().answeredEpoch(data.memberEpoch());
        if (data.assignment() == null || heartbeat.virtualByPhysical().isEmpty()) {
            return;
        }
        var assigned = data.assignment().topicPartitions();
        List<String> names = assigned.stream()
                .map(topic -> cluster.topicName(toJava(topic.topicId())).orElse(null))
                .toList();
        if (names.contains(null)) {
            // Too new for the metadata (or recreated): the client could not resolve the broker's id. Withhold the
            // assignment and forget the member, so its next heartbeat brings the assignment back.
            data.setAssignment(null);
            data.setHeartbeatIntervalMs(Math.min(data.heartbeatIntervalMs(), RETRY_HEARTBEAT_INTERVAL_MS));
            members.remove(new ConsumerGroupMemberRegistry.Key(heartbeat.groupId(), memberId));
            refresher.refresh();
            return;
        }
        for (int i = 0; i < assigned.size(); i++) {
            String virtual = heartbeat.virtualByPhysical().get(names.get(i));
            if (virtual != null) {
                Uuid physicalId = assigned.get(i).topicId();
                Uuid virtualId = VirtualTopicManager.topicId(virtual, physicalId);
                heartbeat.member().assigned(virtualId, physicalId);
                assigned.get(i).setTopicId(virtualId);
            }
        }
    }

    /// Replaces the virtual topic ids among the owned partitions with the broker's.
    private void translateOwned(ConsumerGroupHeartbeatRequestData data, ConsumerGroupMemberRegistry.Member member) {
        if (data.topicPartitions() == null) {
            return;
        }
        // Two ids of the client can be one of the broker's, after its subscription moved from one name to another.
        Map<Uuid, ConsumerGroupHeartbeatRequestData.TopicPartitions> owned = new LinkedHashMap<>();
        for (ConsumerGroupHeartbeatRequestData.TopicPartitions topic : data.topicPartitions()) {
            topic.setTopicId(physicalId(topic.topicId(), member));
            var first = owned.putIfAbsent(topic.topicId(), topic);
            if (first != null) {
                var partitions = new LinkedHashSet<>(first.partitions());
                partitions.addAll(topic.partitions());
                first.setPartitions(new ArrayList<>(partitions));
            }
        }
        data.setTopicPartitions(new ArrayList<>(owned.values()));
    }

    /// The broker's id for the topic the client knows as `clientId`: the one it was assigned as, else, for a member
    /// the gateway lost, the one behind the configured virtual topic with that id. Any other id is the broker's own.
    private Uuid physicalId(Uuid clientId, ConsumerGroupMemberRegistry.Member member) {
        Uuid known = member == null ? null : member.physicalId(clientId);
        if (known != null) {
            return known;
        }
        return virtualTopics.findById(clientId, cluster)
                .map(VirtualTopicManager.VirtualTopicId::physicalId)
                .orElse(clientId);
    }

    private static UUID toJava(Uuid id) {
        return new UUID(id.getMostSignificantBits(), id.getLeastSignificantBits());
    }

    private void refuse(GatewayContext context, Errors error, String message) {
        var response = new ConsumerGroupHeartbeatResponseData()
                .setErrorCode(error.code())
                .setErrorMessage(message);
        context.shortCircuit(new ShortCircuitResult(apiKey(), VirtualTopicState.from(context).apiVersion(), response));
    }
}
