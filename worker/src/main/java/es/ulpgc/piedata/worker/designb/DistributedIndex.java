package es.ulpgc.piedata.worker.designb;

import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.map.LocalMapStats;
import com.hazelcast.partition.Partition;
import com.hazelcast.partition.PartitionService;
import com.hazelcast.replicatedmap.ReplicatedMap;
import es.ulpgc.piedata.common.datamart.CanonicalExport;
import es.ulpgc.piedata.common.datamart.IndexedBook;
import es.ulpgc.piedata.worker.cluster.ClusterNode;

import java.io.OutputStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Design B: one logical inverted index whose partitions (by term) and their backups live in the
 * RAM of the cluster members (docs/INDEX.md §3).
 *
 * <ul>
 *   <li>{@code index.postings} (IMap, partitioned by term, 1 backup): term to {@link TermPostings}.</li>
 *   <li>{@code index.bookterms} (IMap, partitioned by book, 1 backup): the terms of each book, to
 *       remove its old postings when it is indexed again.</li>
 *   <li>{@code index.visible} (ReplicatedMap, a full copy on every member): the visible books and
 *       their metadata. A book is visible to search exactly when it has an entry here.</li>
 *   <li>{@code index.manifest} (IMap, 1 backup): entry {@code version}, incremented at every
 *       publication.</li>
 * </ul>
 */
public final class DistributedIndex {

    public static final String POSTINGS = "index.postings";
    public static final String BOOK_TERMS = "index.bookterms";
    public static final String VISIBLE = "index.visible";
    public static final String MANIFEST = "index.manifest";
    static final String VERSION_KEY = "version";
    private static final long WRITE_TIMEOUT_S = 120;

    private final HazelcastInstance hz;
    private final IMap<String, TermPostings> postings;
    private final IMap<Long, String[]> bookTerms;
    private final ReplicatedMap<Long, BookMeta> visible;
    private final IMap<String, Long> manifest;

    public DistributedIndex(HazelcastInstance hz) {
        this.hz = hz;
        this.postings = hz.getMap(POSTINGS);
        this.bookTerms = hz.getMap(BOOK_TERMS);
        this.visible = hz.getReplicatedMap(VISIBLE);
        this.manifest = hz.getMap(MANIFEST);
    }

    /**
     * Publishes one indexed book (docs/INDEX.md §3.2). Idempotent; safe to repeat after a crash:
     * <ol>
     *   <li>hide the book (remove it from {@code index.visible}) if it was visible;</li>
     *   <li>remove its previous postings, if any (terms from {@code index.bookterms});</li>
     *   <li>record its new terms, then merge its postings on the owners of the terms;</li>
     *   <li>make it visible and increment the index version.</li>
     * </ol>
     * Searches ignore postings of books that are not visible, so a query never sees half a book.
     *
     * @return the new index version
     */
    public long publish(IndexedBook book, String node, String worker) {
        long id = book.bookId();
        visible.remove(id);
        String[] old = bookTerms.get(id);
        if (old != null && old.length > 0) {
            removePostings(id, old);
        }
        String[] terms = book.postings().keySet().toArray(new String[0]);
        bookTerms.set(id, terms);
        addPostings(id, book.postings());
        visible.put(id, BookMeta.of(id, book.metadata(), book.nTokens(), book.sha256(), node, worker));
        return manifest.executeOnKey(VERSION_KEY, new IndexProcessors.BumpVersion());
    }

    /** Hides a book and removes its postings (used by tests and re-index tools). */
    public void remove(long bookId) {
        visible.remove(bookId);
        String[] old = bookTerms.get(bookId);
        if (old != null) {
            removePostings(bookId, old);
        }
        bookTerms.delete(bookId);
        manifest.executeOnKey(VERSION_KEY, new IndexProcessors.BumpVersion());
    }

    /**
     * Sends one AddPostings per partition, carrying only that partition's terms, and waits for
     * all of them (owner and synchronous backup written).
     */
    private void addPostings(long bookId, Map<String, int[]> all) {
        Map<Integer, HashMap<String, int[]>> byPartition = new HashMap<>();
        PartitionService ps = hz.getPartitionService();
        all.forEach((term, positions) ->
                byPartition.computeIfAbsent(ps.getPartition(term).getPartitionId(), k -> new HashMap<>())
                        .put(term, positions));
        List<CompletableFuture<?>> pending = new ArrayList<>(byPartition.size());
        for (HashMap<String, int[]> group : byPartition.values()) {
            CompletionStage<Map<String, Boolean>> f =
                    postings.submitToKeys(group.keySet(), new IndexProcessors.AddPostings(bookId, group));
            pending.add(f.toCompletableFuture());
        }
        await(pending, "add postings of book " + bookId);
    }

    private void removePostings(long bookId, String[] terms) {
        Map<Integer, Set<String>> byPartition = new HashMap<>();
        PartitionService ps = hz.getPartitionService();
        for (String t : terms) {
            byPartition.computeIfAbsent(ps.getPartition(t).getPartitionId(), k -> new HashSet<>()).add(t);
        }
        List<CompletableFuture<?>> pending = new ArrayList<>(byPartition.size());
        IndexProcessors.RemoveBook remove = new IndexProcessors.RemoveBook(bookId);
        for (Set<String> group : byPartition.values()) {
            pending.add(postings.submitToKeys(group, remove).toCompletableFuture());
        }
        await(pending, "remove postings of book " + bookId);
    }

    private static void await(List<CompletableFuture<?>> pending, String what) {
        try {
            CompletableFuture.allOf(pending.toArray(new CompletableFuture[0])).get(WRITE_TIMEOUT_S, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted: " + what, e);
        } catch (ExecutionException e) {
            throw new IllegalStateException(what + " failed: " + e.getCause(), e.getCause());
        } catch (TimeoutException e) {
            throw new IllegalStateException(what + " timed out after " + WRITE_TIMEOUT_S + " s", e);
        }
    }

    /**
     * Book id to tf for each term, computed on the members that own the terms (distributed path):
     * only frequencies travel, never positions. Terms absent from the index are absent from the map.
     */
    public Map<String, Map<Long, Integer>> termFrequenciesOnOwners(Set<String> terms) {
        Map<String, HashMap<Long, Integer>> raw = postings.executeOnKeys(terms, new IndexProcessors.TermFrequencies());
        Map<String, Map<Long, Integer>> out = new HashMap<>();
        raw.forEach((term, tf) -> {
            if (tf != null && !tf.isEmpty()) {
                out.put(term, tf);
            }
        });
        return out;
    }

    /** Same result as {@link #termFrequenciesOnOwners}, computed here after copying the postings. */
    public Map<String, Map<Long, Integer>> termFrequenciesLocally(Set<String> terms) {
        Map<String, Map<Long, Integer>> out = new HashMap<>();
        postings.getAll(terms).forEach((term, p) -> {
            Map<Long, Integer> tf = new HashMap<>();
            p.books().forEach((id, positions) -> tf.put(id, positions.length));
            if (!tf.isEmpty()) {
                out.put(term, tf);
            }
        });
        return out;
    }

    public BookMeta visibleBook(long bookId) {
        return visible.get(bookId);
    }

    public boolean isVisible(long bookId) {
        return visible.containsKey(bookId);
    }

    /** Number of visible books on this member's copy of {@code index.visible} (N of TF-IDF). */
    public int visibleBooks() {
        return visible.size();
    }

    public long version() {
        Long v = manifest.get(VERSION_KEY);
        return v == null ? 0 : v;
    }

    /** Member that owns the partition of a term (evidence of where a query step runs). */
    public Member ownerOf(String term) {
        return hz.getPartitionService().getPartition(term).getOwner();
    }

    /**
     * Canonical export (Stage 1 SPEC §7) of the visible books: same bytes as the Stage 2 datamart
     * for the same books, so its SHA-256 on the golden books must equal spec/golden/expected.sha256.
     */
    public void exportCanonical(OutputStream out) {
        TreeSet<String> terms = new TreeSet<>(CanonicalExport.UTF8_ORDER);
        terms.addAll(postings.keySet());
        CanonicalExport export = new CanonicalExport(out);
        List<String> batch = new ArrayList<>(1000);
        for (String term : terms) {
            batch.add(term);
            if (batch.size() == 1000) {
                exportBatch(batch, export);
                batch.clear();
            }
        }
        exportBatch(batch, export);
        export.finish();
    }

    private void exportBatch(List<String> batch, CanonicalExport export) {
        if (batch.isEmpty()) {
            return;
        }
        Map<String, TermPostings> values = postings.getAll(new HashSet<>(batch));
        for (String term : batch) {           // batch is in UTF-8 order
            TermPostings p = values.get(term);
            if (p == null) {
                continue;
            }
            p.books().forEach((id, positions) -> {   // ascending ids
                if (visible.containsKey(id)) {
                    export.add(term, id, positions.length, csv(positions));
                }
            });
        }
    }

    private static String csv(int[] positions) {
        StringBuilder sb = new StringBuilder(positions.length * 6);
        for (int i = 0; i < positions.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(positions[i]);
        }
        return sb.toString();
    }

    /** Placement of the index: partitions owned per member, entries owned and backed up here. */
    public Map<String, Object> placement() {
        Map<String, Integer> owned = new TreeMap<>();
        for (Partition p : hz.getPartitionService().getPartitions()) {
            Member m = p.getOwner();
            String name = m == null ? "unassigned" : m.getAttribute(ClusterNode.ATTR_NODE) + "/"
                    + m.getAttribute(ClusterNode.ATTR_WORKER) + " " + m.getAddress();
            owned.merge(name, 1, Integer::sum);
        }
        LocalMapStats stats = postings.getLocalMapStats();
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("partitions_owned_per_member", owned);
        m.put("cluster_safe", hz.getPartitionService().isClusterSafe());
        m.put("local_owned_terms", stats.getOwnedEntryCount());
        m.put("local_backup_terms", stats.getBackupEntryCount());
        m.put("local_owned_bytes", stats.getOwnedEntryMemoryCost());
        m.put("local_backup_bytes", stats.getBackupEntryMemoryCost());
        return m;
    }

    public Map<String, Object> stats() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("design", "B");
        m.put("index_version", version());
        m.put("visible_books", visibleBooks());
        m.put("terms", postings.size());
        return m;
    }
}
