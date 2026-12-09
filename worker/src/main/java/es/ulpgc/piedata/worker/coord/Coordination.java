package es.ulpgc.piedata.worker.coord;

import com.hazelcast.core.HazelcastInstance;
import es.ulpgc.piedata.common.http.ApiException;
import es.ulpgc.piedata.common.http.BadRequestException;
import es.ulpgc.piedata.common.json.Json;
import es.ulpgc.piedata.worker.WorkerConfig;
import io.javalin.Javalin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * The coordination layer of one worker (docs/COORDINATION.md): task store, document store, jobs,
 * the lease reaper and the internal admin routes. It runs on every worker, whatever its roles:
 * every member owns some partitions of the {@code tasks} map and must reap their leases.
 */
public final class Coordination implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(Coordination.class);

    private final TaskStore tasks;
    private final DocumentStore documents;
    private final JobService jobs;
    private final List<TaskRunner> runners = new CopyOnWriteArrayList<>();
    private final ScheduledExecutorService reaper;

    private Coordination(TaskStore tasks, DocumentStore documents, JobService jobs, long reaperIntervalMs) {
        this.tasks = tasks;
        this.documents = documents;
        this.jobs = jobs;
        this.reaper = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "lease-reaper");
            t.setDaemon(true);
            return t;
        });
        reaper.scheduleWithFixedDelay(this::reap, reaperIntervalMs, reaperIntervalMs, TimeUnit.MILLISECONDS);
    }

    public static Coordination start(WorkerConfig cfg, HazelcastInstance hz) {
        TaskSettings settings = TaskSettings.from(cfg.raw());
        TaskStore tasks = new TaskStore(hz, settings, cfg.nodeId(), cfg.workerId());
        DocumentStore documents = new DocumentStore(hz, cfg.dataDir());
        JobService jobs = new JobService(hz, tasks, cfg.raw().getPath("corpus.dir"), cfg.nodeId(), cfg.workerId());
        LOG.info("coordination started: lease {} ms, renewal {} ms, max attempts {}, reaper every {} ms",
                settings.leaseMs(), settings.renewMs(), settings.maxAttempts(), settings.reaperIntervalMs());
        return new Coordination(tasks, documents, jobs, settings.reaperIntervalMs());
    }

    public TaskStore tasks() {
        return tasks;
    }

    public DocumentStore documents() {
        return documents;
    }

    public JobService jobs() {
        return jobs;
    }

    /**
     * The ordering rule of docs/COORDINATION.md §1: store the document (two copies) first, then
     * create its index task. Idempotent: a repeated call rewrites the same document and finds the
     * index task already present.
     */
    public void storeDocumentAndQueueIndex(Document doc, String jobId) {
        documents.put(doc);
        tasks.create(TaskType.INDEX, doc.getBookId(), jobId);
    }

    /** Starts a task loop for a role; it is stopped by {@link #close()}. */
    public TaskRunner startRunner(TaskType type, int threads, TaskHandler handler) {
        TaskRunner runner = new TaskRunner(type, threads, tasks, handler).start();
        runners.add(runner);
        return runner;
    }

    private void reap() {
        try {
            tasks.expireLeases();
        } catch (RuntimeException e) {
            LOG.debug("reaper skipped: {}", e.toString());
        }
    }

    /** Internal routes (not exposed by the gateway). */
    public void registerRoutes(Javalin app) {
        app.post("/admin/jobs", ctx -> {
            Integer count = null;
            String c = ctx.queryParam("count");
            if (c != null && !c.isBlank()) {
                try {
                    count = Integer.parseInt(c.trim());
                } catch (NumberFormatException e) {
                    throw new BadRequestException("invalid_count", "count must be an integer");
                }
            }
            String ids = ctx.queryParam("ids");
            if (ids != null && (ctx.queryParam("manifest") != null || count != null)) {
                throw new BadRequestException("invalid_job", "give either ids or manifest/count, not both");
            }
            try {
                Job job = ids != null ? jobs.submitIds(ids) : jobs.submit(ctx.queryParam("manifest"), count);
                ctx.status(201).result(Json.write(job.toMap()));
            } catch (IllegalArgumentException e) {
                throw new BadRequestException(ids != null ? "invalid_ids" : "invalid_manifest", e.getMessage());
            }
        });
        app.get("/admin/jobs/{id}", ctx -> {
            String id = ctx.pathParam("id");
            Job job = jobs.get(id).orElseThrow(() -> new ApiException(404, "job_not_found", "no job " + id));
            Map<String, Object> body = new LinkedHashMap<>(job.toMap());
            body.put("tasks", tasks.summary(id));
            ctx.result(Json.write(body));
        });
        app.get("/admin/tasks/summary", ctx -> {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("tasks", tasks.summary(null));
            body.put("documents", documents.size());
            ctx.result(Json.write(body));
        });
        app.get("/admin/tasks/{id}", ctx -> {
            String id = ctx.pathParam("id");
            Task t = tasks.get(id).orElseThrow(() -> new ApiException(404, "task_not_found", "no task " + id));
            ctx.result(Json.write(t.toMap()));
        });
        app.get("/admin/documents/{bookId}", ctx -> {
            long bookId;
            try {
                bookId = Long.parseLong(ctx.pathParam("bookId"));
            } catch (NumberFormatException e) {
                throw new BadRequestException("invalid_book_id", "book id must be an integer");
            }
            Document d = documents.get(bookId)
                    .orElseThrow(() -> new ApiException(404, "document_not_found", "no document " + bookId));
            Map<String, Object> body = new LinkedHashMap<>(d.summary());
            body.put("checksums_valid", d.verify());
            ctx.result(Json.write(body));
        });
    }

    public Map<String, Object> status() {
        Map<String, Object> m = new LinkedHashMap<>();
        for (TaskRunner r : runners) {
            m.put(r.status().get("type").toString(), r.status());
        }
        return m;
    }

    @Override
    public void close() {
        runners.forEach(TaskRunner::close);
        runners.clear();
        reaper.shutdownNow();
    }
}
