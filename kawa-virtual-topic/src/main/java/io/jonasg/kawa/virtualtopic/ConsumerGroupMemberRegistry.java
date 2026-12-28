package io.jonasg.kawa.virtualtopic;

import org.apache.kafka.common.Uuid;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/// Remembers what ConsumerGroupHeartbeat (KIP-848) leaves out: a member names its subscribed topics only when they
/// change, yet an assignment to translate back to virtual names can arrive in the response to any later heartbeat.
///
/// Members are keyed by group and member id rather than by connection, since a member may reconnect. Entries are
/// dropped when the member leaves, or after an idle TTL far above the heartbeat interval. A member the gateway does
/// not know, after a restart for instance, is made to send its subscription again.
public final class ConsumerGroupMemberRegistry {

    private static final long TTL_NANOS = TimeUnit.MINUTES.toNanos(5);

    public record Key(String groupId, String memberId) {
    }

    public static final class Member {

        private final Map<Uuid, Uuid> physicalIds = new ConcurrentHashMap<>();
        private volatile List<String> subscribedTopics = List.of();
        private volatile boolean renamed;
        private volatile int answeredEpoch;
        private volatile long lastSeenNanos = System.nanoTime();

        /// The topics the member subscribes to, under the names it used.
        public List<String> subscribedTopics() {
            return subscribedTopics;
        }

        public void subscribedTopics(List<String> topics) {
            this.subscribedTopics = List.copyOf(topics);
        }

        /// Whether the broker was ever sent other names than the member's. It stays set, so the broker is told
        /// when the configuration no longer renames anything.
        public boolean renamed() {
            return renamed;
        }

        public void markRenamed() {
            this.renamed = true;
        }

        /// Remembers the member epoch the member was last answered with here.
        public void answeredEpoch(int epoch) {
            this.answeredEpoch = epoch;
        }

        /// Whether a member sending `epoch` was answered elsewhere since it was last seen here, by another replica
        /// or while virtual topics were switched off, so what is remembered of it may be outdated.
        public boolean outdatedAt(int epoch) {
            return answeredEpoch > 0 && answeredEpoch != epoch;
        }

        /// Remembers that the member was assigned the broker's topic `physicalId` as `clientId`.
        public void assigned(Uuid clientId, Uuid physicalId) {
            physicalIds.put(clientId, physicalId);
        }

        /// The broker's id of the topic the member was assigned as `clientId`, or `null` if it was not.
        public Uuid physicalId(Uuid clientId) {
            return physicalIds.get(clientId);
        }
    }

    private final Map<Key, Member> members = new ConcurrentHashMap<>();
    private volatile long prunedAtNanos = System.nanoTime();

    /// The member, or `null` if unknown.
    public Member find(Key key) {
        prune();
        Member member = members.get(key);
        if (member != null) {
            member.lastSeenNanos = System.nanoTime();
        }
        return member;
    }

    public void put(Key key, Member member) {
        prune();
        member.lastSeenNanos = System.nanoTime();
        members.put(key, member);
    }

    public void remove(Key key) {
        members.remove(key);
    }

    private void prune() {
        long now = System.nanoTime();
        if (now - prunedAtNanos < TTL_NANOS) {
            return;
        }
        prunedAtNanos = now;
        members.values().removeIf(member -> now - member.lastSeenNanos > TTL_NANOS);
    }
}
