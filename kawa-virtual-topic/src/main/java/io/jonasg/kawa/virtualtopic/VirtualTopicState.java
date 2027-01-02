package io.jonasg.kawa.virtualtopic;

import io.jonasg.kawa.core.GatewayContext;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.protocol.Errors;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.SequencedSet;
import java.util.Set;
import java.util.function.Supplier;

/// State a virtual-topic transform keeps between a request and its response, to transform the
/// response. Lives on the request's [GatewayContext].
public final class VirtualTopicState {

    private final Map<String, String> physicalToVirtual = new LinkedHashMap<>();
    private final Set<String> hiddenTopics = new HashSet<>();
    private final Set<MetadataResponseData.MetadataResponseTopic> verbatimTopics =
            Collections.newSetFromMap(new IdentityHashMap<>());
    private final Map<TopicPartition, Long> fetchOffsets = new HashMap<>();
    private int fetchSessionId;
    private boolean offsetFetchAllTopics;
    private short apiVersion;
    private List<String> rejectedCreateTopics = List.of();
    private List<String> rejectedDeleteTopics = List.of();
    private Set<String> requestedTopics;
    private final SequencedSet<Uuid> askedTopicIds = new LinkedHashSet<>();
    private final Map<Uuid, Optional<VirtualTopicManager.VirtualTopicId>> foundByTopicId = new HashMap<>();
    private final Map<Uuid, VirtualTopicManager.VirtualTopicId> translatedTopicIds = new LinkedHashMap<>();
    private final Set<Uuid> forwardedTopicIds = new HashSet<>();

    /// The state of the request `context` belongs to, created on first use.
    public static VirtualTopicState from(GatewayContext context) {
        VirtualTopicState existing = context.state(VirtualTopicState.class);
        if (existing == null) {
            existing = new VirtualTopicState();
            context.state(VirtualTopicState.class, existing);
        }
        return existing;
    }

    /// Remembers that this request named `physical` as `virtual`, so the response can be renamed back.
    public void record(
            String physical,
            String virtual
    ) {
        physicalToVirtual.put(physical, virtual);
    }

    /// Keeps `virtual` (a virtual or the physical name) out of this response: a physical topic is listed under its own
    /// name and each of its virtual topics, and the principal may not see this one. Recorded by authorization, which runs before the response is renamed.
    public void hide(String name) {
        hiddenTopics.add(name);
    }

    /// Whether `name` must be left out of this response, see [#hide].
    public boolean isHidden(String name) {
        return hiddenTopics.contains(name);
    }

    /// Marks a Metadata response entry the gateway answered itself, under the exact name the client asked for:
    /// the transform must not rename it. Compared by identity, since a broker entry may carry the same name.
    public void keepName(MetadataResponseData.MetadataResponseTopic topic) {
        verbatimTopics.add(topic);
    }

    /// Whether the entry keeps its name, see [#keepName].
    public boolean keepsName(MetadataResponseData.MetadataResponseTopic topic) {
        return verbatimTopics.contains(topic);
    }

    /// The name this request used for `physical`, or `null` when the request did not rename it.
    public String virtualFor(String physical) {
        return physicalToVirtual.get(physical);
    }

    /// Every rename this request recorded, physical name to virtual name, as an immutable copy.
    public Map<String, String> physicalToVirtual() {
        return Map.copyOf(physicalToVirtual);
    }

    /// The fetch session the request named and did not close, `0` when it named none.
    public int fetchSessionId() {
        return fetchSessionId;
    }

    /// Remembers the offset the Fetch request asked `partition` (physical topic) from.
    public void fetchOffset(TopicPartition partition, long offset) {
        fetchOffsets.put(partition, offset);
    }

    /// The offset the Fetch request asked `partition` (physical topic) from, if it named it.
    public OptionalLong fetchOffset(TopicPartition partition) {
        Long offset = fetchOffsets.get(partition);
        return offset == null ? OptionalLong.empty() : OptionalLong.of(offset);
    }

    /// Every fetch offset the request named, by physical topic partition, as an immutable copy.
    public Map<TopicPartition, Long> fetchOffsets() {
        return Map.copyOf(fetchOffsets);
    }

    /// Records the fetch session the request named.
    public void fetchSessionId(int sessionId) {
        this.fetchSessionId = sessionId;
    }

    /// Whether the OffsetFetch request asked for every topic the group committed (no topics listed). Its
    /// response then names topics the request never mentioned, so they are renamed from the configured
    /// virtual topics instead of from this request's renames.
    public boolean offsetFetchAllTopics() {
        return offsetFetchAllTopics;
    }

    /// Records whether the OffsetFetch request asked for every committed topic.
    public void offsetFetchAllTopics(boolean value) {
        this.offsetFetchAllTopics = value;
    }

    /// The request's wire version, needed to build a response the gateway answers itself
    /// (a [io.jonasg.kawa.core.ShortCircuitResult]).
    public short apiVersion() {
        return apiVersion;
    }

    /// Records the request's wire version.
    public void apiVersion(short version) {
        this.apiVersion = version;
    }

    /// The topics a CreateTopics request named that are virtual topics: they are not sent to the broker,
    /// and the response reports each of them as refused.
    public List<String> rejectedCreateTopics() {
        return rejectedCreateTopics;
    }

    /// Records the virtual topics a CreateTopics request named.
    public void rejectedCreateTopics(List<String> rejected) {
        this.rejectedCreateTopics = rejected;
    }

    /// The topics a DeleteTopics request named that are virtual topics: they are not sent to the broker,
    /// and the response reports each of them as refused.
    public List<String> rejectedDeleteTopics() {
        return rejectedDeleteTopics;
    }

    /// Records the virtual topics a DeleteTopics request named.
    public void rejectedDeleteTopics(List<String> rejected) {
        this.rejectedDeleteTopics = rejected;
    }

    /// Records the topics a Metadata request named, as the client named them.
    public void requestedTopics(Set<String> topics) {
        this.requestedTopics = Set.copyOf(topics);
    }

    /// Whether the response may list `topic`: the request named it (as the client did), or named no topics.
    public boolean wasRequested(String topic) {
        return requestedTopics == null || requestedTopics.contains(topic);
    }

    /// Records a topic id a Metadata request asked for, as the client sent it.
    public void askTopicId(Uuid topicId) {
        askedTopicIds.add(topicId);
    }

    /// The distinct topic ids the request asked for, in request order. Empty for a lookup by name or of all topics.
    public SequencedSet<Uuid> askedTopicIds() {
        return Collections.unmodifiableSequencedSet(askedTopicIds);
    }

    /// The virtual topic with id `topicId`, looked up with `lookup` only the first time: authorization and the
    /// transform must get the same answer, also when the metadata or the configuration changes in between.
    public Optional<VirtualTopicManager.VirtualTopicId> virtualTopicWithId(
            Uuid topicId,
            Supplier<Optional<VirtualTopicManager.VirtualTopicId>> lookup
    ) {
        return foundByTopicId.computeIfAbsent(topicId, _ -> lookup.get());
    }

    /// Remembers that the broker is asked for `virtual` by the id of its physical topic.
    public void translateTopicId(VirtualTopicManager.VirtualTopicId virtual) {
        translatedTopicIds.put(virtual.id(), virtual);
    }

    /// The virtual topic ids the broker is asked for by another id.
    public Collection<VirtualTopicManager.VirtualTopicId> translatedTopicIds() {
        return translatedTopicIds.values();
    }

    /// Whether the broker is asked for `physicalId` on behalf of a virtual topic id.
    public boolean isTranslatedTo(Uuid physicalId) {
        return translatedTopicIds.values().stream().anyMatch(virtual -> virtual.physicalId().equals(physicalId));
    }

    /// Remembers that the broker is asked for `topicId` as the client sent it.
    public void forwardTopicId(Uuid topicId) {
        forwardedTopicIds.add(topicId);
    }

    /// Whether the client itself asked for `topicId`, and the broker is asked for it too.
    public boolean forwardsTopicId(Uuid topicId) {
        return forwardedTopicIds.contains(topicId);
    }

    /// Puts an entry for each of `unknownIds`, as a broker writes it for an id it does not know, ahead of the
    /// other entries of `data`, in the order the request asked for them: their place gives nothing away.
    public void answerAsUnknown(MetadataResponseData data, Set<Uuid> unknownIds) {
        if (unknownIds.isEmpty()) {
            return;
        }
        var reordered = new MetadataResponseData.MetadataResponseTopicCollection(unknownIds.size() + data.topics().size());
        for (Uuid topicId : askedTopicIds) {
            if (unknownIds.contains(topicId)) {
                reordered.add(new MetadataResponseData.MetadataResponseTopic()
                        .setName(null)
                        .setTopicId(topicId)
                        .setErrorCode(Errors.UNKNOWN_TOPIC_ID.code()));
            }
        }
        // An entry belongs to one collection at a time: take it out before adding it to the new one.
        Iterator<MetadataResponseData.MetadataResponseTopic> others = data.topics().iterator();
        while (others.hasNext()) {
            MetadataResponseData.MetadataResponseTopic topic = others.next();
            others.remove();
            reordered.add(topic);
        }
        data.setTopics(reordered);
    }
}
