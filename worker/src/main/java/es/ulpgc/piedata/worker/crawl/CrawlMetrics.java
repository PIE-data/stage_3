package es.ulpgc.piedata.worker.crawl;

import com.google.gson.Gson;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.query.Predicate;
import com.hazelcast.query.Predicates;
import es.ulpgc.piedata.common.http.ApiException;
import es.ulpgc.piedata.common.json.Json;
import es.ulpgc.piedata.worker.coord.Coordination;
import es.ulpgc.piedata.worker.coord.Document;
import es.ulpgc.piedata.worker.coord.DocumentStore;
import es.ulpgc.piedata.worker.coord.Job;
import es.ulpgc.piedata.worker.coord.Task;
import es.ulpgc.piedata.worker.coord.TaskStore;
import es.ulpgc.piedata.worker.coord.TaskType;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public final class CrawlMetrics {

    private static final Gson PRETTY_JSON = Json.GSON.newBuilder().setPrettyPrinting().create();

    private final String nodeId;
    private final String workerId;
    private final String sourceUrl;
    private final int threads;
    private final long startedAtMs;

    private final AtomicLong claimedTasks = new AtomicLong();
    private final AtomicLong storedDocuments = new AtomicLong();
    private final AtomicLong skippedAlreadyStored = new AtomicLong();
    private final AtomicLong permanentFailures = new AtomicLong();
    private final AtomicLong transientFailures = new AtomicLong();
    private final AtomicLong downloadedBytes = new AtomicLong();
    private final AtomicLong storedBytes = new AtomicLong();
    private final AtomicLong totalCrawlDurationMs = new AtomicLong();
    private final AtomicLong firstClaimAtMs = new AtomicLong();
    private final AtomicLong lastCompletedAtMs = new AtomicLong();
    private final ConcurrentHashMap<String, AtomicLong> failureCountsByCode = new ConcurrentHashMap<>();

    public CrawlMetrics(String nodeId, String workerId, String sourceUrl, int threads) {
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId must not be null");
        this.workerId = Objects.requireNonNull(workerId, "workerId must not be null");
        this.sourceUrl = Objects.requireNonNull(sourceUrl, "sourceUrl must not be null");
        this.threads = threads;
        this.startedAtMs = System.currentTimeMillis();
    }

    public void recordClaim(long timestampMs) {
        claimedTasks.incrementAndGet();
        firstClaimAtMs.compareAndSet(0L, timestampMs);
    }

    public void recordStored(long rawUtf8Bytes, long documentUtf8Bytes, long durationMs, long completedAtMs) {
        storedDocuments.incrementAndGet();
        downloadedBytes.addAndGet(Math.max(0L, rawUtf8Bytes));
        storedBytes.addAndGet(Math.max(0L, documentUtf8Bytes));
        totalCrawlDurationMs.addAndGet(Math.max(0L, durationMs));
        lastCompletedAtMs.accumulateAndGet(completedAtMs, Math::max);
    }

    public void recordSkippedAlreadyStored(long completedAtMs) {
        skippedAlreadyStored.incrementAndGet();
        lastCompletedAtMs.accumulateAndGet(completedAtMs, Math::max);
    }

    public void recordPermanentFailure(String failureCode) {
        permanentFailures.incrementAndGet();
        String key = (failureCode == null || failureCode.isBlank()) ? "UNKNOWN" : failureCode;
        failureCountsByCode.computeIfAbsent(key, ignored -> new AtomicLong()).incrementAndGet();
    }

    public void recordTransientFailure() {
        transientFailures.incrementAndGet();
    }

    public Map<String, Object> localSnapshot() {
        long firstClaim = firstClaimAtMs.get();
        long lastCompleted = lastCompletedAtMs.get();
        long stored = storedDocuments.get();
        long activeElapsedMs = (firstClaim > 0L && lastCompleted >= firstClaim)
                ? Math.max(1L, lastCompleted - firstClaim)
                : 0L;

        Map<String, Long> failuresByCode = new TreeMap<>();
        failureCountsByCode.forEach((code, counter) -> failuresByCode.put(code, counter.get()));

        Map<String, Object> snapshot = new LinkedHashMap<>();
        snapshot.put("node_id", nodeId);
        snapshot.put("worker_id", workerId);
        snapshot.put("source_url", sourceUrl);
        snapshot.put("threads", threads);
        snapshot.put("claimed_tasks", claimedTasks.get());
        snapshot.put("stored_documents", stored);
        snapshot.put("skipped_already_stored", skippedAlreadyStored.get());
        snapshot.put("permanent_failures", permanentFailures.get());
        snapshot.put("transient_failures", transientFailures.get());
        snapshot.put("failure_codes", failuresByCode);
        snapshot.put("downloaded_bytes", downloadedBytes.get());
        snapshot.put("stored_bytes", storedBytes.get());
        snapshot.put("total_crawl_duration_ms", totalCrawlDurationMs.get());
        snapshot.put("started_at_ms", startedAtMs);
        snapshot.put("started_at", Instant.ofEpochMilli(startedAtMs).toString());
        snapshot.put("first_claim_at_ms", firstClaim == 0L ? null : firstClaim);
        snapshot.put("first_claim_at", isoTimestampOrNull(firstClaim));
        snapshot.put("last_completed_at_ms", lastCompleted == 0L ? null : lastCompleted);
        snapshot.put("last_completed_at", isoTimestampOrNull(lastCompleted));
        snapshot.put("active_elapsed_ms", activeElapsedMs);
        snapshot.put("docs_per_second", computeDocsPerSecond(stored, activeElapsedMs));
        return snapshot;
    }

    public Map<String, Object> clusterReport(HazelcastInstance hazelcast, Coordination coordination, String rawJobId) {
        Objects.requireNonNull(hazelcast, "hazelcast must not be null");
        Objects.requireNonNull(coordination, "coordination must not be null");

        String jobId = normalizeJobId(rawJobId);
        Optional<Job> job = resolveJobIfSpecified(coordination, jobId);
        Collection<Task> crawlTasks = collectCrawlTasks(hazelcast, jobId);
        Map<Long, Document> documentsByBookId = loadDocumentsForTasks(hazelcast, crawlTasks);

        long pendingCount = 0L;
        long claimedCount = 0L;
        long doneCount = 0L;
        long failedCount = 0L;
        long retriedTaskCount = 0L;
        long minTaskCreatedAtMs = Long.MAX_VALUE;
        long maxTerminalUpdatedAtMs = 0L;

        Map<String, Long> failureReasons = new TreeMap<>();
        Map<String, NodeAccumulator> perNodeAccumulators = new TreeMap<>();

        for (Task task : crawlTasks) {
            minTaskCreatedAtMs = Math.min(minTaskCreatedAtMs, task.getCreatedAtMs());
            if (task.getAttempt() > 1) {
                retriedTaskCount++;
            }
            String ownerNode = normalizeNodeName(task.getOwnerNode());
            switch (task.getState()) {
                case Task.PENDING -> pendingCount++;
                case Task.CLAIMED -> {
                    claimedCount++;
                    if (ownerNode != null) {
                        perNodeAccumulators.computeIfAbsent(ownerNode, NodeAccumulator::new).claimedTasks++;
                    }
                }
                case Task.DONE -> {
                    doneCount++;
                    maxTerminalUpdatedAtMs = Math.max(maxTerminalUpdatedAtMs, task.getUpdatedAtMs());
                    if (ownerNode != null) {
                        NodeAccumulator acc = perNodeAccumulators.computeIfAbsent(ownerNode, NodeAccumulator::new);
                        acc.doneTasks++;
                        if (task.getAttempt() > 1) {
                            acc.retriedTasks++;
                        }
                        acc.recordTaskUpdate(task.getUpdatedAtMs());
                    }
                }
                case Task.FAILED -> {
                    failedCount++;
                    maxTerminalUpdatedAtMs = Math.max(maxTerminalUpdatedAtMs, task.getUpdatedAtMs());
                    failureReasons.merge(extractFailureCode(task.getLastError()), 1L, Long::sum);
                    if (ownerNode != null) {
                        NodeAccumulator acc = perNodeAccumulators.computeIfAbsent(ownerNode, NodeAccumulator::new);
                        acc.failedTasks++;
                        if (task.getAttempt() > 1) {
                            acc.retriedTasks++;
                        }
                        acc.recordTaskUpdate(task.getUpdatedAtMs());
                    }
                }
                default -> {
                }
            }
        }

        long verifiedDocumentCount = 0L;
        long corruptedDocumentCount = 0L;
        for (Document doc : documentsByBookId.values()) {
            if (doc.verify()) {
                verifiedDocumentCount++;
            } else {
                corruptedDocumentCount++;
            }
            String crawledNode = Optional.ofNullable(normalizeNodeName(doc.getCrawledByNode())).orElse("unknown");
            NodeAccumulator acc = perNodeAccumulators.computeIfAbsent(crawledNode, NodeAccumulator::new);
            long headerBytes = doc.getHeader().getBytes(StandardCharsets.UTF_8).length;
            long bodyBytes = doc.getBody().getBytes(StandardCharsets.UTF_8).length;
            acc.recordStoredDocument(headerBytes, bodyBytes, doc.getStoredAtMs());
        }

        long totalTasks = crawlTasks.size();
        boolean completed = totalTasks > 0L && pendingCount == 0L && claimedCount == 0L;
        long windowStartMs = resolveWindowStartMs(job, minTaskCreatedAtMs);
        long windowEndMs = completed ? maxTerminalUpdatedAtMs : System.currentTimeMillis();
        long elapsedMs = totalTasks == 0L ? 0L : Math.max(1L, windowEndMs - windowStartMs);

        Map<String, Map<String, Object>> perNodeReport = new LinkedHashMap<>();
        for (Map.Entry<String, NodeAccumulator> entry : perNodeAccumulators.entrySet()) {
            perNodeReport.put(entry.getKey(), entry.getValue().toMap(windowStartMs, elapsedMs));
        }

        Map<String, Object> report = new LinkedHashMap<>();
        report.put("job_id", jobId);
        report.put("completed", completed);
        report.put("total_tasks", totalTasks);
        report.put("pending_tasks", pendingCount);
        report.put("claimed_tasks", claimedCount);
        report.put("done_tasks", doneCount);
        report.put("failed_tasks", failedCount);
        report.put("retried_tasks", retriedTaskCount);
        report.put("stored_documents", (long) documentsByBookId.size());
        report.put("verified_documents", verifiedDocumentCount);
        report.put("corrupted_documents", corruptedDocumentCount);
        report.put("started_at_ms", totalTasks == 0L ? null : windowStartMs);
        report.put("started_at", totalTasks == 0L ? null : Instant.ofEpochMilli(windowStartMs).toString());
        report.put("completed_at_ms", completed ? maxTerminalUpdatedAtMs : null);
        report.put("completed_at", completed ? Instant.ofEpochMilli(maxTerminalUpdatedAtMs).toString() : null);
        report.put("elapsed_ms", elapsedMs);
        report.put("cluster_docs_per_second", computeDocsPerSecond(documentsByBookId.size(), elapsedMs));
        report.put("failure_reasons", failureReasons);
        report.put("per_node", perNodeReport);
        report.put("local_worker", localSnapshot());
        return report;
    }

    public Map<String, Object> writeClusterReportJson(
            Path outputFile,
            HazelcastInstance hazelcast,
            Coordination coordination,
            String jobId
    ) throws IOException {
        Objects.requireNonNull(outputFile, "outputFile must not be null");
        Map<String, Object> report = clusterReport(hazelcast, coordination, jobId);
        Path parent = outputFile.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Files.writeString(outputFile, PRETTY_JSON.toJson(report), StandardCharsets.UTF_8);
        return report;
    }

    private static String normalizeJobId(String rawJobId) {
        if (rawJobId == null || rawJobId.isBlank()) {
            return null;
        }
        return rawJobId.trim();
    }

    private static Optional<Job> resolveJobIfSpecified(Coordination coordination, String jobId) {
        if (jobId == null) {
            return Optional.empty();
        }
        Job job = coordination.jobs().get(jobId)
                .orElseThrow(() -> new ApiException(404, "job_not_found", "no job " + jobId));
        return Optional.of(job);
    }

    private static Collection<Task> collectCrawlTasks(HazelcastInstance hazelcast, String jobId) {
        IMap<String, Task> tasksMap = hazelcast.getMap(TaskStore.MAP);
        Predicate<String, Task> predicate = jobId == null
                ? Predicates.equal("type", TaskType.CRAWL.id())
                : Predicates.and(
                        Predicates.equal("type", TaskType.CRAWL.id()),
                        Predicates.equal("jobId", jobId));
        return tasksMap.values(predicate);
    }

    private static Map<Long, Document> loadDocumentsForTasks(HazelcastInstance hazelcast, Collection<Task> crawlTasks) {
        if (crawlTasks.isEmpty()) {
            return Map.of();
        }
        Set<Long> bookIds = new HashSet<>(crawlTasks.size());
        for (Task task : crawlTasks) {
            bookIds.add(task.getBookId());
        }
        IMap<Long, Document> documentsMap = hazelcast.getMap(DocumentStore.MAP);
        return documentsMap.getAll(bookIds);
    }

    private static long resolveWindowStartMs(Optional<Job> job, long minTaskCreatedAtMs) {
        long startMs = minTaskCreatedAtMs == Long.MAX_VALUE ? System.currentTimeMillis() : minTaskCreatedAtMs;
        if (job.isPresent()) {
            Object createdAt = job.get().toMap().get("created_at");
            if (createdAt != null) {
                long jobCreatedMs = Instant.parse(createdAt.toString()).toEpochMilli();
                startMs = Math.min(startMs, jobCreatedMs);
            }
        }
        return startMs;
    }

    private static String normalizeNodeName(String node) {
        if (node == null || node.isBlank()) {
            return null;
        }
        return node;
    }

    private static String extractFailureCode(String lastError) {
        if (lastError == null || lastError.isBlank()) {
            return "UNKNOWN";
        }
        int separator = lastError.indexOf(':');
        String candidate = (separator > 0 ? lastError.substring(0, separator) : lastError).trim();
        if (!candidate.isEmpty() && candidate.matches("[A-Z0-9_]+")) {
            return candidate;
        }
        if (lastError.contains("lease expired")) {
            return "LEASE_EXPIRED";
        }
        return "TRANSIENT_EXHAUSTED";
    }

    private static double computeDocsPerSecond(long documentCount, long elapsedMs) {
        if (documentCount <= 0L || elapsedMs <= 0L) {
            return 0.0;
        }
        return (documentCount * 1000.0) / elapsedMs;
    }

    private static String isoTimestampOrNull(long epochMs) {
        return epochMs <= 0L ? null : Instant.ofEpochMilli(epochMs).toString();
    }

    private static final class NodeAccumulator {

        private final String nodeId;
        private long storedDocuments;
        private long doneTasks;
        private long failedTasks;
        private long claimedTasks;
        private long retriedTasks;
        private long headerBytes;
        private long bodyBytes;
        private long firstStoredAtMs;
        private long lastStoredAtMs;
        private long lastTaskUpdatedAtMs;

        private NodeAccumulator(String nodeId) {
            this.nodeId = nodeId;
        }

        private void recordStoredDocument(long docHeaderBytes, long docBodyBytes, long storedAtMs) {
            storedDocuments++;
            headerBytes += docHeaderBytes;
            bodyBytes += docBodyBytes;
            if (firstStoredAtMs == 0L || storedAtMs < firstStoredAtMs) {
                firstStoredAtMs = storedAtMs;
            }
            if (storedAtMs > lastStoredAtMs) {
                lastStoredAtMs = storedAtMs;
            }
        }

        private void recordTaskUpdate(long updatedAtMs) {
            if (updatedAtMs > lastTaskUpdatedAtMs) {
                lastTaskUpdatedAtMs = updatedAtMs;
            }
        }

        private Map<String, Object> toMap(long jobStartMs, long clusterElapsedMs) {
            long nodeEndMs = Math.max(lastStoredAtMs, lastTaskUpdatedAtMs);
            long nodeWindowElapsedMs = nodeEndMs > 0L ? Math.max(1L, nodeEndMs - jobStartMs) : 0L;

            Map<String, Object> out = new LinkedHashMap<>();
            out.put("node_id", nodeId);
            out.put("stored_documents", storedDocuments);
            out.put("done_tasks", doneTasks);
            out.put("failed_tasks", failedTasks);
            out.put("claimed_tasks", claimedTasks);
            out.put("retried_tasks", retriedTasks);
            out.put("header_bytes", headerBytes);
            out.put("body_bytes", bodyBytes);
            out.put("total_bytes", headerBytes + bodyBytes);
            out.put("first_stored_at_ms", firstStoredAtMs == 0L ? null : firstStoredAtMs);
            out.put("first_stored_at", isoTimestampOrNull(firstStoredAtMs));
            out.put("last_stored_at_ms", lastStoredAtMs == 0L ? null : lastStoredAtMs);
            out.put("last_stored_at", isoTimestampOrNull(lastStoredAtMs));
            out.put("node_elapsed_ms", nodeWindowElapsedMs);
            out.put("docs_per_second", computeDocsPerSecond(storedDocuments, clusterElapsedMs));
            out.put("node_window_docs_per_second", computeDocsPerSecond(storedDocuments, nodeWindowElapsedMs));
            return out;
        }
    }
}
