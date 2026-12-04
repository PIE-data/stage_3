package es.ulpgc.piedata.worker.designb;

import es.ulpgc.piedata.common.datalake.HashLayout;
import es.ulpgc.piedata.common.datamart.BookIndexer;
import es.ulpgc.piedata.common.datamart.IndexedBook;
import es.ulpgc.piedata.worker.WorkerConfig;
import es.ulpgc.piedata.worker.WorkerContext;
import es.ulpgc.piedata.worker.coord.Document;
import es.ulpgc.piedata.worker.coord.PermanentTaskException;
import es.ulpgc.piedata.worker.coord.Task;
import es.ulpgc.piedata.worker.coord.TaskRunner;
import es.ulpgc.piedata.worker.coord.TaskType;
import es.ulpgc.piedata.worker.roles.Role;
import es.ulpgc.piedata.worker.roles.RoleRunner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Index role of design B: claims {@code index} tasks, reads the document from the
 * {@code documents} map, indexes it with the Stage 2 {@link BookIndexer} and publishes it into the
 * distributed index (docs/INDEX.md §3.2).
 */
public final class DistributedIndexRole implements RoleRunner {

    private static final Logger LOG = LoggerFactory.getLogger(DistributedIndexRole.class);

    private final BookIndexer indexer = BookIndexer.standard();
    private TaskRunner runner;
    private DistributedIndex index;

    @Override
    public Role role() {
        return Role.INDEX;
    }

    @Override
    public void start(WorkerContext ctx) {
        WorkerConfig cfg = ctx.config();
        index = new DistributedIndex(ctx.hazelcast());
        int threads = cfg.raw().getInt("index.threads");
        runner = ctx.coordination().startRunner(TaskType.INDEX, threads,
                task -> handle(task, ctx, cfg.nodeId(), cfg.workerId()));
        LOG.info("design B index role started with {} thread(s)", threads);
    }

    private void handle(Task task, WorkerContext ctx, String node, String worker) throws Exception {
        long id = task.getBookId();
        // The ordering rule guarantees the document exists; missing means it was lost (beyond the
        // declared tolerance) or not yet visible after a migration: retry.
        Document doc = ctx.coordination().documents().get(id)
                .orElseThrow(() -> new IllegalStateException("document " + id + " not found"));
        if (!doc.verify()) {
            throw new PermanentTaskException("CHECKSUM_MISMATCH", "stored document " + id + " does not match its checksums");
        }
        long start = System.nanoTime();
        IndexedBook book = indexer.index(id, doc.getHeader(), doc.getBody().getBytes(StandardCharsets.UTF_8),
                HashLayout.headerPath(id), HashLayout.bodyPath(id),
                Instant.ofEpochMilli(doc.getStoredAtMs()).truncatedTo(ChronoUnit.SECONDS).toString());
        long indexedNs = System.nanoTime();
        long version = index.publish(book, node, worker);
        LOG.info("published book {} as index version {}: {} terms, {} tokens (index {} ms, publish {} ms)",
                id, version, book.postings().size(), book.nTokens(),
                (indexedNs - start) / 1_000_000, (System.nanoTime() - indexedNs) / 1_000_000);
    }

    @Override
    public Optional<String> notReadyReason() {
        return Optional.empty();
    }

    @Override
    public Map<String, Object> status() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("implemented", true);
        m.put("design", "B");
        if (runner != null) {
            m.put("tasks", runner.status());
        }
        return m;
    }

    @Override
    public void close() {
        if (runner != null) {
            runner.close();
        }
    }
}
