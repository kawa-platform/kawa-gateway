package io.jonasg.kawa.dataflows;

import io.jonasg.kawa.dataflows.FlowGraphBuilder.HeldEdge;
import io.jonasg.kawa.dataflows.FlowRecordCodec.EdgeKey;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/// The Kafka Streams internal topics of a graph: repartition and changelog topics named after a Streams application
/// (its name, or the group of its reads, which is its `application.id`) that no other application writes or reads.
final class InternalTopics {

    private final Set<Topic> topics;

    private InternalTopics(Set<Topic> topics) {
        this.topics = topics;
    }

    /// @param streams  the node ids of the Streams applications
    /// @param unfolded the names of the topics to leave as they are
    static InternalTopics of(List<HeldEdge> edges, Set<String> streams, Predicate<String> unfolded) {
        // what a Streams application's internal topics may start with
        Map<Application, Set<String>> prefixes = new HashMap<>();
        Map<Topic, Set<String>> users = new HashMap<>();
        // topics behind a virtual topic of another name, through which others may reach them
        Set<Topic> aliased = new HashSet<>();
        for (HeldEdge held : edges) {
            EdgeKey key = held.key();
            String application = FlowGraphBuilder.applicationId(key);
            users.computeIfAbsent(new Topic(key.virtualCluster(), key.topic()), _ -> new HashSet<>()).add(application);
            if (key.to() != null) {
                users.computeIfAbsent(new Topic(key.virtualCluster(), key.to()), _ -> new HashSet<>()).add(application);
            }
            if (!key.topic().equals(held.edge().physicalTopic())) {
                aliased.add(new Topic(key.virtualCluster(), held.edge().physicalTopic()));
            }
            if (streams.contains(application)) {
                Set<String> of = prefixes.computeIfAbsent(new Application(key.virtualCluster(), application), _ -> new HashSet<>());
                if (key.application() != null) {
                    of.add(key.application());
                }
                if (key.group() != null) {
                    of.add(key.group());
                }
            }
        }
        Set<Topic> internal = new HashSet<>();
        users.forEach((topic, applications) -> {
            if ((topic.name().endsWith("-repartition") || topic.name().endsWith("-changelog")) && !unfolded.test(topic.name()) && !aliased.contains(topic)
                    && owners(topic, prefixes).containsAll(applications)) {
                internal.add(topic);
            }
        });
        return new InternalTopics(internal);
    }

    /// The application nodes whose prefix of the topic's name is the longest; one application may run under several
    /// principals.
    private static Collection<String> owners(Topic topic, Map<Application, Set<String>> prefixes) {
        Set<String> owners = new HashSet<>();
        int longest = 0;
        for (var candidate : prefixes.entrySet()) {
            if (!candidate.getKey().virtualCluster().equals(topic.virtualCluster())) {
                continue;
            }
            for (String prefix : candidate.getValue()) {
                if (prefix.length() < longest || !topic.name().startsWith(prefix + "-")) {
                    continue;
                }
                if (prefix.length() > longest) {
                    longest = prefix.length();
                    owners.clear();
                }
                owners.add(candidate.getKey().id());
            }
        }
        return owners;
    }

    boolean contains(String virtualCluster, String topic) {
        return topics.contains(new Topic(virtualCluster, topic));
    }

    /// Whether the edge touches an internal topic.
    boolean contains(EdgeKey key) {
        return contains(key.virtualCluster(), key.topic())
                || key.to() != null && contains(key.virtualCluster(), key.to());
    }

    private record Topic(String virtualCluster, String name) {
    }

    private record Application(String virtualCluster, String id) {
    }
}
