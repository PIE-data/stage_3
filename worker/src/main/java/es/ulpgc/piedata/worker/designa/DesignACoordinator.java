package es.ulpgc.piedata.worker.designa;

import com.hazelcast.cluster.Member;
import com.hazelcast.core.EntryEvent;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.map.listener.EntryAddedListener;
import com.hazelcast.map.listener.EntryUpdatedListener;
import es.ulpgc.piedata.common.datamart.IndexedBook;
import es.ulpgc.piedata.worker.cluster.ClusterNode;
import es.ulpgc.piedata.worker.roles.Role;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;

public final class DesignACoordinator {

    private static final Logger LOG = LoggerFactory.getLogger(DesignACoordinator.class);

    public static final String MANIFEST_MAP = "index.manifest";
    public static final String DELTAS_MAP = "index.deltas";
    public static final String APPLIED_MAP = "index.applied";
    public static final String PUBLISHED_KEY = "published";
    public static final String COMPACTED_KEY = "compacted";

    private final HazelcastInstance hazelcast;
    private final IMap<String, Long> manifest;
    private final IMap<Long, IndexDelta> deltas;
    private final IMap<String, IndexDelta.WorkerIndexState> applied;

    public DesignACoordinator(HazelcastInstance hazelcast) {
        this.hazelcast = Objects.requireNonNull(hazelcast, "hazelcast must not be null");
        this.manifest = hazelcast.getMap(MANIFEST_MAP);
        this.deltas = hazelcast.getMap(DELTAS_MAP);
        this.applied = hazelcast.getMap(APPLIED_MAP);
    }

    public long publishedVersion() {
        Long value = manifest.get(PUBLISHED_KEY);
        return value == null ? 0L : value;
    }

    public long compactedVersion() {
        Long value = manifest.get(COMPACTED_KEY);
        return value == null ? 0L : value;
    }

    public IndexDelta publishDelta(Collection<IndexedBook> books, String nodeId, String workerId) {
        Objects.requireNonNull(books, "books must not be null");
        if (books.isEmpty()) {
            throw new IllegalArgumentException("cannot publish an empty delta");
        }
        Long assignedVersion = manifest.executeOnKey(PUBLISHED_KEY, new IndexDelta.BumpPublishedVersion());
        if (assignedVersion == null || assignedVersion <= 0L) {
            throw new IllegalStateException("failed to assign published delta version");
        }
        IndexDelta delta = IndexDelta.of(assignedVersion, books, nodeId, workerId, System.currentTimeMillis());
        deltas.set(assignedVersion, delta);
        return delta;
    }

    public Optional<IndexDelta> getDelta(long version) {
        if (version <= 0L) {
            return Optional.empty();
        }
        return Optional.ofNullable(deltas.get(version));
    }

    public int bufferedDeltaCount() {
        return deltas.size();
    }

    public void reportAppliedState(IndexDelta.WorkerIndexState state) {
        Objects.requireNonNull(state, "state must not be null");
        applied.set(state.workerId(), state);
    }

    public void removeWorkerState(String workerId) {
        if (workerId != null && !workerId.isBlank()) {
            applied.delete(workerId);
        }
    }

    public int compactAppliedDeltas() {
        Set<Member> members = hazelcast.getCluster().getMembers();
        Set<String> liveWorkerIds = new HashSet<>();
        Set<String> liveSearchWorkerIds = new HashSet<>();

        for (Member member : members) {
            String workerId = member.getAttribute(ClusterNode.ATTR_WORKER);
            if (workerId != null && !workerId.isBlank()) {
                liveWorkerIds.add(workerId);
                if (memberRunsSearch(member)) {
                    liveSearchWorkerIds.add(workerId);
                }
            }
        }

        for (String recordedWorker : new ArrayList<>(applied.keySet())) {
            if (!liveWorkerIds.contains(recordedWorker)) {
                applied.delete(recordedWorker);
            }
        }

        if (liveSearchWorkerIds.isEmpty()) {
            return 0;
        }

        long minApplied = Long.MAX_VALUE;
        for (String searchWorkerId : liveSearchWorkerIds) {
            IndexDelta.WorkerIndexState state = applied.get(searchWorkerId);
            if (state == null || state.appliedVersion() <= 0L) {
                return 0;
            }
            minApplied = Math.min(minApplied, state.appliedVersion());
        }

        if (minApplied <= 0L || minApplied == Long.MAX_VALUE) {
            return 0;
        }

        TreeSet<Long> removableVersions = new TreeSet<>();
        for (Long version : deltas.keySet()) {
            if (version != null && version <= minApplied) {
                removableVersions.add(version);
            }
        }
        if (removableVersions.isEmpty()) {
            return 0;
        }

        manifest.executeOnKey(COMPACTED_KEY, new IndexDelta.AdvanceWatermark(minApplied));
        int deleted = 0;
        for (Long version : removableVersions) {
            deltas.delete(version);
            deleted++;
        }
        LOG.info("compacted {} delta(s) up to version {}", deleted, minApplied);
        return deleted;
    }

    public List<IndexDelta.WorkerIndexState> findSnapshotPeers(String selfWorkerId, long minimumVersion) {
        Set<String> liveWorkerIds = new HashSet<>();
        for (Member member : hazelcast.getCluster().getMembers()) {
            String workerId = member.getAttribute(ClusterNode.ATTR_WORKER);
            if (workerId != null && !workerId.isBlank()) {
                liveWorkerIds.add(workerId);
            }
        }

        List<IndexDelta.WorkerIndexState> candidates = new ArrayList<>();
        for (IndexDelta.WorkerIndexState state : applied.values()) {
            if (state == null || state.workerId().equals(selfWorkerId)) {
                continue;
            }
            if (!liveWorkerIds.contains(state.workerId())) {
                continue;
            }
            if (state.appliedVersion() <= 0L || state.appliedVersion() < minimumVersion) {
                continue;
            }
            String endpoint = state.httpEndpoint();
            if (endpoint == null || endpoint.isBlank() || endpoint.endsWith(":0")) {
                continue;
            }
            candidates.add(state);
        }

        candidates.sort(Comparator
                .comparing(IndexDelta.WorkerIndexState::ready).reversed()
                .thenComparing(Comparator.comparingLong(IndexDelta.WorkerIndexState::appliedVersion).reversed()));
        return candidates;
    }

    public Map<String, Map<String, Object>> peersSummary() {
        Map<String, Map<String, Object>> summary = new TreeMap<>();
        for (IndexDelta.WorkerIndexState state : applied.values()) {
            if (state != null) {
                summary.put(state.nodeId() + "/" + state.workerId(), state.toMap());
            }
        }
        return summary;
    }

    public Map<String, Object> clusterIndexSummary() {
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("design", "A");
        summary.put("published_version", publishedVersion());
        summary.put("compacted_version", compactedVersion());
        summary.put("buffered_deltas", bufferedDeltaCount());
        summary.put("search_replicas", peersSummary());
        return summary;
    }

    public UUID addPublishedListener(Runnable onPublishedChanged) {
        Objects.requireNonNull(onPublishedChanged, "onPublishedChanged must not be null");
        PublishedVersionListener listener = new PublishedVersionListener(onPublishedChanged);
        return manifest.addEntryListener(listener, PUBLISHED_KEY, false);
    }

    public void removePublishedListener(UUID listenerId) {
        if (listenerId != null && hazelcast.getLifecycleService().isRunning()) {
            manifest.removeEntryListener(listenerId);
        }
    }

    private static boolean memberRunsSearch(Member member) {
        String rolesAttr = member.getAttribute(ClusterNode.ATTR_ROLES);
        if (rolesAttr == null || rolesAttr.isBlank()) {
            return false;
        }
        for (String token : rolesAttr.split(",")) {
            if (Role.SEARCH.id().equalsIgnoreCase(token.trim())) {
                return true;
            }
        }
        return false;
    }

    private static final class PublishedVersionListener
            implements EntryAddedListener<String, Long>, EntryUpdatedListener<String, Long> {

        private final Runnable callback;

        private PublishedVersionListener(Runnable callback) {
            this.callback = callback;
        }

        @Override
        public void entryAdded(EntryEvent<String, Long> event) {
            callback.run();
        }

        @Override
        public void entryUpdated(EntryEvent<String, Long> event) {
            callback.run();
        }
    }
}
