package es.ulpgc.piedata.worker.coord;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import es.ulpgc.piedata.common.config.AppConfig;
import es.ulpgc.piedata.worker.Worker;
import es.ulpgc.piedata.worker.WorkerConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The coordination layer on a real two-member cluster in one JVM (docs/COORDINATION.md):
 * exclusive claims, takeover after a member crashes, document copies and job submission.
 * Leases are shortened to keep the test fast.
 */
class CoordinationClusterTest {

    private static final HttpClient CLIENT = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    @TempDir
    Path dir;

    private final List<Worker> workers = new ArrayList<>();
    private final String cluster = "coordination-test-" + ProcessHandle.current().pid() + "-" + System.nanoTime();

    @AfterEach
    void stopAll() {
        workers.forEach(Worker::close);
    }

    private Worker start(String workerId) throws Exception {
        Map<String, String> env = new HashMap<>();
        env.put("WORKER_ROLES", "search");
        env.put("NODE_ID", "node-" + workerId);
        env.put("WORKER_ID", workerId);
        env.put("SERVER_PORT", "0");
        env.put("SERVER_BIND", "127.0.0.1");
        env.put("ADVERTISE_HOST", "127.0.0.1");
        env.put("HZ_CLUSTER_NAME", cluster);
        env.put("HZ_PORT", "6001");
        env.put("HZ_MEMBERS", "127.0.0.1");
        env.put("HZ_JOIN_WAIT_S", "1");
        env.put("TASK_LEASE_MS", "1500");
        env.put("TASK_RENEW_MS", "300");
        env.put("TASK_REAPER_INTERVAL_MS", "200");
        env.put("TASK_IDLE_POLL_MS", "50");
        env.put("DATA_DIR", dir.resolve(workerId).toString());
        env.put("CORPUS_DIR", dir.toString());
        WorkerConfig cfg = WorkerConfig.from(AppConfig.load(WorkerConfig.DEFAULTS, env, new Properties()));
        Worker w = new Worker(cfg).start();
        workers.add(w);
        return w;
    }

    /**
     * Two workers of one cluster (a new cluster name for every test), started from a healthy
     * baseline: every partition has its backup on the other member. Killing a member while the
     * initial migration is still running can lose the partitions not yet copied (beyond the
     * declared tolerance), which is why the chaos tests (#7) also start from a safe cluster.
     */
    private List<Worker> twoWorkers() throws Exception {
        Worker a = start("wa");
        Worker b = start("wb");
        assertEquals(2, b.hazelcast().getCluster().getMembers().size());
        await("cluster safe (all backups in place)", () ->
                a.hazelcast().getPartitionService().isClusterSafe() && b.hazelcast().getPartitionService().isClusterSafe());
        return List.of(a, b);
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        await(what, Duration.ofSeconds(30), condition);
    }

    private static void await(String what, Duration timeout, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!holds(condition)) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(50);
        }
    }

    /** A query can fail while partitions migrate after a crash: treat it as "not yet". */
    private static boolean holds(BooleanSupplier condition) {
        try {
            return condition.getAsBoolean();
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static TaskHandler storeDocument(Worker w) {
        return task -> w.coordination().storeDocumentAndQueueIndex(
                Document.of(task.getBookId(), "header " + task.getBookId(), "body of book " + task.getBookId(),
                        "node-" + w.hazelcast().getName(), w.hazelcast().getName()),
                task.getJobId());
    }

    @Test
    void concurrentClaimsNeverGiveTheSameTaskToTwoWorkers() throws Exception {
        List<Worker> ws = twoWorkers();
        TaskStore anyStore = ws.get(0).coordination().tasks();
        for (long id = 1; id <= 60; id++) {
            assertTrue(anyStore.create(TaskType.CRAWL, id, "job-race"));
        }
        ConcurrentLinkedQueue<String> claims = new ConcurrentLinkedQueue<>();
        ExecutorService pool = Executors.newFixedThreadPool(8);
        for (Worker w : ws) {
            for (int t = 0; t < 4; t++) {
                pool.submit(() -> {
                    Optional<Task> c;
                    while ((c = w.coordination().tasks().claim(TaskType.CRAWL)).isPresent()) {
                        claims.add(c.get().getTaskId());
                    }
                });
            }
        }
        pool.shutdown();
        assertTrue(pool.awaitTermination(60, TimeUnit.SECONDS));
        assertEquals(60, claims.size(), "every task claimed once");
        assertEquals(60, new HashSet<>(claims).size(), "no task claimed twice");
    }

    @Test
    void tasksOfACrashedWorkerAreTakenOverWithoutLossOrDuplicates() throws Exception {
        List<Worker> ws = twoWorkers();
        Worker a = ws.get(0);
        Worker b = ws.get(1);
        Files.write(dir.resolve("manifest_30.txt"),
                LongStream.rangeClosed(101, 130).mapToObj(Long::toString).toList());
        Job job = a.coordination().jobs().submit("30", null);
        assertEquals(30, job.getCreated());

        // Worker A claims 3 tasks and hangs on them (as if it froze), keeping its leases alive.
        CountDownLatch never = new CountDownLatch(1);
        CountDownLatch aHolds = new CountDownLatch(3);
        a.coordination().startRunner(TaskType.CRAWL, 3, task -> {
            aHolds.countDown();
            never.await();
        });
        assertTrue(aHolds.await(10, TimeUnit.SECONDS), "worker A holds 3 tasks");

        // Worker B does the rest.
        b.coordination().startRunner(TaskType.CRAWL, 2, storeDocument(b));
        TaskStore bTasks = b.coordination().tasks();
        await("27 tasks done by B", () -> bTasks.summary(job.getJobId()).get("crawl").getOrDefault(Task.DONE, 0L) == 27);

        // Crash of worker A: no clean shutdown, its leases are no longer renewed.
        Set<String> heldByA = new HashSet<>();
        for (long id = 101; id <= 130; id++) {
            Task t = bTasks.get(TaskType.CRAWL, id).orElseThrow();
            if (Task.CLAIMED.equals(t.getState())) {
                assertEquals("wa", t.getOwnerWorker());
                heldByA.add(t.getTaskId());
            }
        }
        assertEquals(3, heldByA.size());
        a.hazelcast().getLifecycleService().terminate();

        // A terminated member can require the full default 60-second heartbeat timeout to leave.
        await("all 30 crawl tasks done", Duration.ofSeconds(90), () ->
                bTasks.summary(job.getJobId()).get("crawl").getOrDefault(Task.DONE, 0L) == 30);

        // No task lost with member A and none duplicated: one crawl and one index task per book.
        assertEquals(60, bTasks.size(), "30 crawl + 30 index tasks");
        for (String id : heldByA) {
            Task t = bTasks.get(id).orElseThrow();
            assertEquals("wb", t.getOwnerWorker(), id + " taken over by B");
            assertEquals(2, t.getAttempt(), id + " second attempt");
            assertTrue(t.getLastError().contains("lease expired"), t.getLastError());
        }
        DocumentStore docs = b.coordination().documents();
        assertEquals(30, docs.size(), "one document per book, none lost with member A");
        for (long id = 101; id <= 130; id++) {
            assertTrue(docs.get(id).orElseThrow().verify(), "checksums of book " + id);
            assertTrue(Files.exists(dir.resolve("wb").resolve("datalake")), "local disk copy written");
        }
        Map<String, Long> index = bTasks.summary(job.getJobId()).get("index");
        assertEquals(30L, index.get(Task.PENDING), "one index task per stored document");
        never.countDown();
    }

    @Test
    void jobsAreIdempotentAndReportedOverHttp() throws Exception {
        List<Worker> ws = twoWorkers();
        Files.write(dir.resolve("ids.txt"), List.of("# comment", "11", "12", "", "13", "14", "15", "16"));
        String base = "http://127.0.0.1:" + ws.get(1).httpPort();
        String manifest = dir.resolve("ids.txt").toString();

        JsonObject first = post(base + "/admin/jobs?count=5&manifest=" + manifest, 201);
        assertEquals(5, first.get("created").getAsInt());
        JsonObject second = post(base + "/admin/jobs?manifest=" + manifest, 201);
        assertEquals(1, second.get("created").getAsInt(), "only book 16 is new");
        assertEquals(5, second.get("already_present").getAsInt());

        HttpResponse<String> progress = CLIENT.send(HttpRequest.newBuilder(
                URI.create(base + "/admin/jobs/" + first.get("job_id").getAsString())).build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, progress.statusCode(), progress.body());
        JsonObject tasks = JsonParser.parseString(progress.body()).getAsJsonObject().getAsJsonObject("tasks");
        assertEquals(5, tasks.getAsJsonObject("crawl").get("PENDING").getAsInt());

        post(base + "/admin/jobs?manifest=" + dir.resolve("missing.txt"), 400);

        // a job of single books, without a manifest file (freshness benchmark, #8)
        JsonObject byIds = post(base + "/admin/jobs?ids=16,17", 201);
        assertEquals(2, byIds.get("requested").getAsInt());
        assertEquals(1, byIds.get("created").getAsInt(), "book 16 already has a crawl task");
        post(base + "/admin/jobs?ids=17,x", 400);
        post(base + "/admin/jobs?ids=18&count=1", 400);
    }

    private static JsonObject post(String url, int expectedStatus) throws Exception {
        HttpResponse<String> r = CLIENT.send(HttpRequest.newBuilder(URI.create(url))
                .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(expectedStatus, r.statusCode(), r.body());
        return JsonParser.parseString(r.body()).getAsJsonObject();
    }
}
