package es.ulpgc.piedata.worker.designa;

import com.hazelcast.core.HazelcastInstanceNotActiveException;
import es.ulpgc.piedata.common.config.AppConfig;
import es.ulpgc.piedata.common.config.ConfigException;
import es.ulpgc.piedata.common.datalake.HashLayout;
import es.ulpgc.piedata.common.datamart.BookIndexer;
import es.ulpgc.piedata.common.datamart.IndexedBook;
import es.ulpgc.piedata.worker.WorkerConfig;
import es.ulpgc.piedata.worker.WorkerContext;
import es.ulpgc.piedata.worker.coord.Coordination;
import es.ulpgc.piedata.worker.coord.Document;
import es.ulpgc.piedata.worker.coord.PermanentTaskException;
import es.ulpgc.piedata.worker.coord.Task;
import es.ulpgc.piedata.worker.coord.TaskStore;
import es.ulpgc.piedata.worker.coord.TaskType;
import es.ulpgc.piedata.worker.roles.Role;
import es.ulpgc.piedata.worker.roles.RoleRunner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public final class LocalIndexRole implements RoleRunner {

    private static final Logger LOG = LoggerFactory.getLogger(LocalIndexRole.class);

    public static final String KEY_THREADS = "index.threads";
    public static final String KEY_BATCH_SIZE = "index.a.batch.size";
    public static final String KEY_BATCH_WAIT_MS = "index.a.batch.wait.ms";
    public static final String FAILURE_CHECKSUM_MISMATCH = "CHECKSUM_MISMATCH";

    private static final int DEFAULT_THREADS = 2;
    private static final int DEFAULT_BATCH_SIZE = 16;
    private static final int DEFAULT_BATCH_WAIT_MS = 25;

    private record IndexedCandidate(Task task, IndexedBook book, long claimedAtNanos) {
    }

    private final BookIndexer indexer = BookIndexer.standard();
    private final AtomicBoolean running = new AtomicBoolean();
    private final AtomicInteger busyLoops = new AtomicInteger();
    private final AtomicLong claimedTasks = new AtomicLong();
    private final AtomicLong doneTasks = new AtomicLong();
    private final AtomicLong retriedTasks = new AtomicLong();
    private final AtomicLong failedTasks = new AtomicLong();
    private final AtomicLong rejectedTasks = new AtomicLong();
    private final AtomicLong deltasPublished = new AtomicLong();
    private final AtomicLong booksPublished = new AtomicLong();

    private volatile Coordination coordination;
    private volatile TaskStore taskStore;
    private volatile DesignACoordinator deltaCoordinator;
    private volatile String nodeId;
    private volatile String workerId;
    private volatile int threads;
    private volatile int batchSize;
    private volatile int batchWaitMs;
    private ExecutorService batchLoops;
    private ScheduledExecutorService leaseRenewals;

    @Override
    public Role role() {
        return Role.INDEX;
    }

    @Override
    public void start(WorkerContext context) {
        Objects.requireNonNull(context, "context must not be null");
        WorkerConfig cfg = context.config();
        AppConfig raw = cfg.raw();

        this.threads = validatePositive(KEY_THREADS, raw.getInt(KEY_THREADS, DEFAULT_THREADS));
        this.batchSize = validatePositive(KEY_BATCH_SIZE, raw.getInt(KEY_BATCH_SIZE, DEFAULT_BATCH_SIZE));
        this.batchWaitMs = validateNonNegative(KEY_BATCH_WAIT_MS, raw.getInt(KEY_BATCH_WAIT_MS, DEFAULT_BATCH_WAIT_MS));
        this.nodeId = cfg.nodeId();
        this.workerId = cfg.workerId();
        this.coordination = context.coordination();
        this.taskStore = context.coordination().tasks();
        this.deltaCoordinator = new DesignACoordinator(context.hazelcast());

        if (!running.compareAndSet(false, true)) {
            return;
        }

        AtomicInteger threadNumber = new AtomicInteger();
        this.batchLoops = Executors.newFixedThreadPool(
                threads,
                r -> daemonThread(r, "index-a-batch-" + threadNumber.incrementAndGet()));
        this.leaseRenewals = Executors.newSingleThreadScheduledExecutor(
                r -> daemonThread(r, "index-a-lease-renewal"));

        for (int i = 0; i < threads; i++) {
            batchLoops.submit(this::runBatchLoop);
        }
        LOG.info("design A index role started with {} thread(s), batchSize={}, batchWaitMs={}",
                threads, batchSize, batchWaitMs);
    }

    @Override
    public Optional<String> notReadyReason() {
        if (!running.get() || deltaCoordinator == null) {
            return Optional.of("design A index role not started");
        }
        return Optional.empty();
    }

    @Override
    public Map<String, Object> status() {
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("implemented", true);
        status.put("design", "A");
        status.put("threads", threads);
        status.put("batch_size", batchSize);
        status.put("batch_wait_ms", batchWaitMs);
        status.put("deltas_published", deltasPublished.get());
        status.put("books_published", booksPublished.get());
        if (deltaCoordinator != null) {
            status.put("published_version", deltaCoordinator.publishedVersion());
            status.put("compacted_version", deltaCoordinator.compactedVersion());
            status.put("buffered_deltas", deltaCoordinator.bufferedDeltaCount());
        }
        Map<String, Object> tasks = new LinkedHashMap<>();
        tasks.put("type", TaskType.INDEX.id());
        tasks.put("threads", threads);
        tasks.put("running", running.get());
        tasks.put("busy", busyLoops.get());
        tasks.put("claimed", claimedTasks.get());
        tasks.put("done", doneTasks.get());
        tasks.put("retried", retriedTasks.get());
        tasks.put("failed", failedTasks.get());
        tasks.put("rejected", rejectedTasks.get());
        status.put("tasks", tasks);
        return status;
    }

    @Override
    public void close() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        if (batchLoops != null) {
            batchLoops.shutdownNow();
            try {
                if (!batchLoops.awaitTermination(10, TimeUnit.SECONDS)) {
                    LOG.warn("design A index batch threads still running after 10 s");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (leaseRenewals != null) {
            leaseRenewals.shutdownNow();
        }
        LOG.info("design A index role stopped: deltasPublished={}, booksPublished={}",
                deltasPublished.get(), booksPublished.get());
    }

    private void runBatchLoop() {
        long idlePollMs = taskStore.settings().idlePollMs();
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                Optional<Task> firstTask = taskStore.claim(TaskType.INDEX);
                if (firstTask.isEmpty()) {
                    Thread.sleep(idlePollMs);
                    continue;
                }
                processBatchStartingWith(firstTask.get());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (HazelcastInstanceNotActiveException e) {
                if (running.get()) {
                    LOG.error("design A index loop stops: cluster member is no longer active");
                }
                return;
            } catch (RuntimeException e) {
                if (running.get()) {
                    LOG.warn("design A index loop error: {}", e.toString());
                    sleepQuietly(idlePollMs);
                }
            }
        }
    }

    private void processBatchStartingWith(Task firstTask) {
        CopyOnWriteArrayList<Task> activeClaims = new CopyOnWriteArrayList<>();
        List<Long> claimStartNanos = new ArrayList<>(batchSize);
        activeClaims.add(firstTask);
        claimStartNanos.add(System.nanoTime());
        claimedTasks.incrementAndGet();
        busyLoops.incrementAndGet();

        long renewMs = taskStore.settings().renewMs();
        ScheduledFuture<?> renewal = leaseRenewals.scheduleAtFixedRate(
                () -> renewActiveClaims(activeClaims), renewMs, renewMs, TimeUnit.MILLISECONDS);

        try {
            collectAdditionalTasks(activeClaims, claimStartNanos);
            indexAndPublishBatch(activeClaims, claimStartNanos);
        } finally {
            renewal.cancel(false);
            busyLoops.decrementAndGet();
        }
    }

    private void collectAdditionalTasks(CopyOnWriteArrayList<Task> activeClaims, List<Long> claimStartNanos) {
        boolean waitedForStragglers = false;
        while (activeClaims.size() < batchSize && running.get() && !Thread.currentThread().isInterrupted()) {
            Optional<Task> next = taskStore.claim(TaskType.INDEX);
            if (next.isPresent()) {
                activeClaims.add(next.get());
                claimStartNanos.add(System.nanoTime());
                claimedTasks.incrementAndGet();
                continue;
            }
            if (!waitedForStragglers && batchWaitMs > 0) {
                waitedForStragglers = true;
                try {
                    Thread.sleep(batchWaitMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                continue;
            }
            return;
        }
    }

    private void indexAndPublishBatch(List<Task> batchTasks, List<Long> claimStartNanos) {
        List<IndexedCandidate> readyToPublish = new ArrayList<>(batchTasks.size());
        long batchBuildStartNanos = System.nanoTime();

        for (int i = 0; i < batchTasks.size(); i++) {
            Task task = batchTasks.get(i);
            long taskStartNanos = claimStartNanos.get(i);

            if (!running.get() || Thread.currentThread().isInterrupted()) {
                releaseStoppingTasks(batchTasks.subList(i, batchTasks.size()));
                releaseStoppingCandidates(readyToPublish);
                return;
            }

            try {
                IndexedBook indexedBook = buildIndexedBook(task);
                readyToPublish.add(new IndexedCandidate(task, indexedBook, taskStartNanos));
            } catch (PermanentTaskException e) {
                String reason = e.code() + ": " + e.getMessage();
                recordOutcome(taskStore.failTask(task, reason, true, elapsedMs(taskStartNanos)));
            } catch (RuntimeException e) {
                recordOutcome(taskStore.failTask(task, e.toString(), false, elapsedMs(taskStartNanos)));
            }
        }

        if (readyToPublish.isEmpty()) {
            return;
        }

        if (!running.get() || Thread.currentThread().isInterrupted()) {
            releaseStoppingCandidates(readyToPublish);
            return;
        }

        List<IndexedBook> books = new ArrayList<>(readyToPublish.size());
        for (IndexedCandidate candidate : readyToPublish) {
            books.add(candidate.book());
        }

        long buildMs = elapsedMs(batchBuildStartNanos);
        long publishStartNanos = System.nanoTime();
        IndexDelta delta;
        try {
            delta = deltaCoordinator.publishDelta(books, nodeId, workerId);
        } catch (HazelcastInstanceNotActiveException e) {
            throw e;
        } catch (RuntimeException e) {
            for (IndexedCandidate candidate : readyToPublish) {
                recordOutcome(taskStore.failTask(
                        candidate.task(),
                        "delta publication failed: " + e,
                        false,
                        elapsedMs(candidate.claimedAtNanos())));
            }
            return;
        }

        long publishMs = elapsedMs(publishStartNanos);
        deltasPublished.incrementAndGet();
        booksPublished.addAndGet(books.size());

        for (IndexedCandidate candidate : readyToPublish) {
            recordOutcome(taskStore.completeTask(candidate.task(), elapsedMs(candidate.claimedAtNanos())));
        }
        LOG.info("published design A delta v{} with {} book(s) (index {} ms, publish {} ms)",
                delta.version(), delta.bookCount(), buildMs, publishMs);
    }

    private IndexedBook buildIndexedBook(Task task) throws PermanentTaskException {
        long bookId = task.getBookId();
        Document doc = coordination.documents().get(bookId)
                .orElseThrow(() -> new IllegalStateException("document " + bookId + " not found"));
        if (!doc.verify()) {
            throw new PermanentTaskException(
                    FAILURE_CHECKSUM_MISMATCH,
                    "stored document " + bookId + " does not match its SHA-256 checksums");
        }
        String ingestedAt = Instant.ofEpochMilli(doc.getStoredAtMs()).truncatedTo(ChronoUnit.SECONDS).toString();
        return indexer.index(
                bookId,
                doc.getHeader(),
                doc.getBody().getBytes(StandardCharsets.UTF_8),
                HashLayout.headerPath(bookId),
                HashLayout.bodyPath(bookId),
                ingestedAt);
    }

    private void renewActiveClaims(List<Task> tasks) {
        for (Task task : tasks) {
            try {
                if (!taskStore.renew(task)) {
                    LOG.warn("lease of {} attempt {} lost while indexing batch", task.getTaskId(), task.getAttempt());
                }
            } catch (HazelcastInstanceNotActiveException e) {
                return;
            } catch (RuntimeException e) {
                LOG.warn("lease renewal of {} failed: {}", task.getTaskId(), e.toString());
            }
        }
    }

    private void releaseStoppingTasks(List<Task> tasks) {
        boolean interrupted = Thread.interrupted();
        try {
            for (Task task : tasks) {
                recordOutcome(taskStore.failTask(task, "worker stopping", false, 0L));
            }
        } catch (HazelcastInstanceNotActiveException ignored) {
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void releaseStoppingCandidates(List<IndexedCandidate> candidates) {
        if (candidates.isEmpty()) {
            return;
        }
        List<Task> tasks = new ArrayList<>(candidates.size());
        for (IndexedCandidate candidate : candidates) {
            tasks.add(candidate.task());
        }
        releaseStoppingTasks(tasks);
    }

    private void recordOutcome(TaskStore.Outcome outcome) {
        switch (outcome) {
            case DONE -> doneTasks.incrementAndGet();
            case RETRY -> retriedTasks.incrementAndGet();
            case FAILED -> failedTasks.incrementAndGet();
            case REJECTED -> rejectedTasks.incrementAndGet();
        }
    }

    private static long elapsedMs(long startNanos) {
        return Math.max(0L, (System.nanoTime() - startNanos) / 1_000_000L);
    }

    private static int validatePositive(String key, int value) {
        if (value <= 0) {
            throw new ConfigException("configuration key '" + key + "' must be positive, got " + value);
        }
        return value;
    }

    private static int validateNonNegative(String key, int value) {
        if (value < 0) {
            throw new ConfigException("configuration key '" + key + "' must not be negative, got " + value);
        }
        return value;
    }

    private static Thread daemonThread(Runnable runnable, String name) {
        Thread thread = new Thread(runnable, name);
        thread.setDaemon(true);
        return thread;
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
