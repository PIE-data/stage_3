package es.ulpgc.piedata.worker.designb;

import com.hazelcast.partition.MigrationListener;
import com.hazelcast.partition.MigrationState;
import com.hazelcast.partition.ReplicaMigrationEvent;
import es.ulpgc.piedata.common.config.AppConfig;
import es.ulpgc.piedata.common.datamart.BookIndexer;
import es.ulpgc.piedata.common.datamart.Datamart;
import es.ulpgc.piedata.common.datamart.IndexedBook;
import es.ulpgc.piedata.common.json.Json;
import es.ulpgc.piedata.search.SearchRequest;
import es.ulpgc.piedata.search.SearchService;
import es.ulpgc.piedata.worker.Worker;
import es.ulpgc.piedata.worker.WorkerConfig;
import es.ulpgc.piedata.worker.coord.Document;
import es.ulpgc.piedata.worker.coord.Task;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.zip.GZIPInputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Design B on a two-member cluster in one JVM, checked against the Stage 1/2 oracles:
 * the canonical export of the 20 golden books equals {@code spec/golden/expected.sha256}, and every
 * search returns exactly the Stage 2 SQLite answer (same JSON, bit-identical scores).
 */
class DesignBClusterTest {

    private static final HttpClient CLIENT = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private static final Path SPEC = Files.isDirectory(Path.of("..", "spec")) ? Path.of("..", "spec") : Path.of("spec");

    @TempDir
    Path dir;

    private final List<Worker> workers = new ArrayList<>();
    private final String cluster = "design-b-test-" + ProcessHandle.current().pid() + "-" + System.nanoTime();

    @AfterEach
    void stopAll() {
        workers.forEach(Worker::close);
    }

    // ---------------------------------------------------------------- golden data

    private static List<Long> goldenIds() throws IOException {
        return Files.readAllLines(SPEC.resolve("golden").resolve("manifest_20.txt")).stream()
                .map(String::strip).filter(s -> !s.isEmpty() && !s.startsWith("#")).map(Long::parseLong).sorted().toList();
    }

    private static String header(long id) throws IOException {
        return Files.readString(SPEC.resolve("golden").resolve("headers").resolve(id + ".header.txt"), StandardCharsets.UTF_8);
    }

    private static byte[] body(long id) {
        try (InputStream in = new GZIPInputStream(Files.newInputStream(
                SPEC.resolve("golden").resolve("bodies").resolve(id + ".body.txt.gz")))) {
            return in.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String expectedSha256() throws IOException {
        return Files.readString(SPEC.resolve("golden").resolve("expected.sha256")).strip().split("\\s+")[0];
    }

    private static String sha256(byte[] data) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
    }

    private static List<IndexedBook> goldenBooks() throws IOException {
        BookIndexer indexer = BookIndexer.standard();
        List<IndexedBook> books = new ArrayList<>();
        for (long id : goldenIds()) {
            books.add(indexer.index(id, header(id), body(id), "datalake/" + id + ".header.txt",
                    "datalake/" + id + ".body.txt", "2026-10-01T00:00:00Z"));
        }
        return books;
    }

    // ---------------------------------------------------------------- cluster

    private Worker start(String workerId) throws Exception {
        Map<String, String> env = new HashMap<>();
        env.put("WORKER_ROLES", "index,search");
        env.put("DESIGN", "B");
        env.put("NODE_ID", "node-" + workerId);
        env.put("WORKER_ID", workerId);
        env.put("SERVER_PORT", "0");
        env.put("SERVER_BIND", "127.0.0.1");
        env.put("ADVERTISE_HOST", "127.0.0.1");
        env.put("HZ_CLUSTER_NAME", cluster);
        env.put("HZ_PORT", "6101");
        env.put("HZ_MEMBERS", "127.0.0.1");
        env.put("HZ_JOIN_WAIT_S", "1");
        env.put("TASK_LEASE_MS", "5000");
        env.put("TASK_RENEW_MS", "1000");
        env.put("TASK_REAPER_INTERVAL_MS", "200");
        env.put("TASK_IDLE_POLL_MS", "50");
        env.put("DATA_DIR", dir.resolve(workerId).toString());
        env.put("CORPUS_DIR", dir.toString());
        Worker w = new Worker(WorkerConfig.from(AppConfig.load(WorkerConfig.DEFAULTS, env, new Properties()))).start();
        workers.add(w);
        return w;
    }

    private List<Worker> twoSafeWorkers() throws Exception {
        Worker a = start("wa");
        Worker b = start("wb");
        await("cluster safe", () -> a.hazelcast().getPartitionService().isClusterSafe()
                && b.hazelcast().getPartitionService().isClusterSafe());
        return List.of(a, b);
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (true) {
            try {
                if (condition.getAsBoolean()) {
                    return;
                }
            } catch (RuntimeException e) {
                // migration in progress: try again
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(100);
        }
    }

    private static String export(DistributedIndex index) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        index.exportCanonical(out);
        return sha256(out.toByteArray());
    }

    // ---------------------------------------------------------------- tests

    @Test
    void indexRoleBuildsTheGoldenIndexAndSearchMatchesStage2() throws Exception {
        List<Worker> ws = twoSafeWorkers();
        Worker a = ws.get(0);
        Worker b = ws.get(1);
        List<Long> ids = goldenIds();

        // Documents stored as the crawl role will store them; the index roles of both workers
        // pick the index tasks up.
        for (long id : ids) {
            a.coordination().storeDocumentAndQueueIndex(
                    Document.of(id, header(id), new String(body(id), StandardCharsets.UTF_8), "node-wa", "wa"), "job-golden");
        }
        DistributedIndex onA = new DistributedIndex(a.hazelcast());
        DistributedIndex onB = new DistributedIndex(b.hazelcast());
        await("20 index tasks done", () -> a.coordination().tasks().summary("job-golden")
                .get("index").getOrDefault(Task.DONE, 0L) == ids.size());
        await("20 books visible on both members", () -> onA.visibleBooks() == ids.size() && onB.visibleBooks() == ids.size());
        assertTrue(onB.version() >= ids.size(), "at least one version per published book (a retried task publishes again)");

        // Stage 1 oracle: same index, byte for byte.
        assertEquals(expectedSha256(), export(onB));

        // Stage 2 oracle: the same books in the SQLite datamart, searched by the Stage 2 service.
        Path stage2 = dir.resolve("stage2");
        try (Datamart d = Datamart.open(Datamart.defaultFile(stage2))) {
            d.writeAll(goldenBooks());
        }
        SearchService oracle = new SearchService(stage2);
        DistributedSearch owners = new DistributedSearch(onA, DistributedSearch.Mode.OWNERS);
        DistributedSearch local = new DistributedSearch(onB, DistributedSearch.Mode.LOCAL);

        int nonEmpty = 0;
        for (SearchRequest r : requests()) {
            String expected = Json.write(oracle.search(r));
            assertEquals(expected, Json.write(owners.search(r).response()), "owners mode, q=" + r.query());
            assertEquals(expected, Json.write(local.search(r).response()), "local mode, q=" + r.query());
            if (oracle.search(r).total() > 0) {
                nonEmpty++;
            }
        }
        assertTrue(nonEmpty >= 20, "the comparison must include queries with results, got " + nonEmpty);

        // Same answer through HTTP, with the index version used.
        String term = topTerms(goldenBooks().get(0), 1).get(0);
        HttpResponse<String> http = CLIENT.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + b.httpPort()
                + "/search?q=" + URLEncoder.encode(term, StandardCharsets.UTF_8) + "&limit=5")).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, http.statusCode(), http.body());
        assertEquals(Json.write(oracle.search(SearchRequest.parse(term, null, null, null, null, "5"))), http.body());
        assertEquals(String.valueOf(onB.version()), http.headers().firstValue("X-Index-Version").orElseThrow());
    }

    @Test
    void reindexingABookKeepsTheIndexIdenticalAndCrashOfAMemberLosesNothing() throws Exception {
        List<Worker> ws = twoSafeWorkers();
        Worker a = ws.get(0);
        Worker b = ws.get(1);
        DistributedIndex onA = new DistributedIndex(a.hazelcast());
        List<IndexedBook> books = goldenBooks();
        for (IndexedBook book : books) {
            onA.publish(book, "node-wa", "wa");
        }
        onA.publish(books.get(3), "node-wa", "wa");               // indexed twice (retry after a crash)
        DistributedIndex onB = new DistributedIndex(b.hazelcast());
        await("visible on B", () -> onB.visibleBooks() == books.size());
        assertEquals(expectedSha256(), export(onB), "re-indexing does not duplicate postings");

        a.hazelcast().getLifecycleService().terminate();          // crash of member A
        await("B alone and safe", () -> b.hazelcast().getCluster().getMembers().size() == 1
                && b.hazelcast().getPartitionService().isClusterSafe());
        assertEquals(expectedSha256(), export(onB), "backups promoted: the whole index survives on B");
    }

    @Test
    void continuousQueriesAndReadinessSurvivePartitionMigrationWhenThirdWorkerJoins() throws Exception {
        List<Worker> ws = twoSafeWorkers();
        Worker a = ws.get(0);
        Worker b = ws.get(1);
        DistributedIndex onA = new DistributedIndex(a.hazelcast());
        DistributedIndex onB = new DistributedIndex(b.hazelcast());
        List<IndexedBook> books = goldenBooks();
        for (IndexedBook book : books) {
            onA.publish(book, "node-wa", "wa");
        }
        await("20 books visible on A and B", () -> onA.visibleBooks() == books.size() && onB.visibleBooks() == books.size());
        await("2-member cluster safe", () -> a.hazelcast().getPartitionService().isClusterSafe()
                && b.hazelcast().getPartitionService().isClusterSafe());

        // Reference answers from the Stage 2 SQLite oracle for the golden index.
        Path stage2 = dir.resolve("stage2-migration");
        try (Datamart d = Datamart.open(Datamart.defaultFile(stage2))) {
            d.writeAll(books);
        }
        SearchService oracle = new SearchService(stage2);
        List<String> queryPaths = new ArrayList<>();
        List<String> expectedBodies = new ArrayList<>();
        for (SearchRequest r : requests().subList(0, 20)) {
            queryPaths.add(toSearchPath(r));
            expectedBodies.add(Json.write(oracle.search(r)));
        }
        // Also include high-hit queries built directly from the golden books.
        for (IndexedBook book : books.subList(0, 3)) {
            List<String> top = topTerms(book, 2);
            SearchRequest single = SearchRequest.parse(top.get(0), null, null, null, null, "20");
            queryPaths.add(toSearchPath(single));
            expectedBodies.add(Json.write(oracle.search(single)));
            SearchRequest pair = SearchRequest.parse(top.get(0) + " " + top.get(1), null, null, null, null, "20");
            queryPaths.add(toSearchPath(pair));
            expectedBodies.add(Json.write(oracle.search(pair)));
        }

        AtomicBoolean stop = new AtomicBoolean(false);
        AtomicInteger completed = new AtomicInteger();
        AtomicInteger migrationsCompleted = new AtomicInteger();
        AtomicInteger queriesDuringMigration = new AtomicInteger();
        AtomicBoolean migrating = new AtomicBoolean(false);
        List<String> mismatches = new CopyOnWriteArrayList<>();
        List<String> errors = new CopyOnWriteArrayList<>();
        List<String> notReady = new CopyOnWriteArrayList<>();
        List<Worker> targets = List.of(a, b);

        MigrationListener listener = new MigrationListener() {
            @Override
            public void migrationStarted(MigrationState state) {
                migrating.set(true);
            }

            @Override
            public void migrationFinished(MigrationState state) {
                migrating.set(false);
            }

            @Override
            public void replicaMigrationCompleted(ReplicaMigrationEvent event) {
                migrationsCompleted.incrementAndGet();
            }

            @Override
            public void replicaMigrationFailed(ReplicaMigrationEvent event) {
            }
        };
        a.hazelcast().getPartitionService().addMigrationListener(listener);

        Thread querier = new Thread(() -> {
            int i = 0;
            while (!stop.get()) {
                Worker target = targets.get(i % targets.size());
                int qi = i % queryPaths.size();
                boolean inMigration = migrating.get();
                try {
                    HttpResponse<String> ready = CLIENT.send(
                            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + target.httpPort() + "/health/ready"))
                                    .timeout(Duration.ofSeconds(5)).build(),
                            HttpResponse.BodyHandlers.ofString());
                    if (ready.statusCode() != 200) {
                        notReady.add("port=" + target.httpPort() + " status=" + ready.statusCode() + " body=" + ready.body());
                    }

                    HttpResponse<String> resp = CLIENT.send(
                            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + target.httpPort() + queryPaths.get(qi)))
                                    .timeout(Duration.ofSeconds(10)).build(),
                            HttpResponse.BodyHandlers.ofString());
                    if (resp.statusCode() != 200) {
                        errors.add("port=" + target.httpPort() + " path=" + queryPaths.get(qi)
                                + " status=" + resp.statusCode() + " body=" + resp.body());
                    } else if (!expectedBodies.get(qi).equals(resp.body())) {
                        mismatches.add("port=" + target.httpPort() + " path=" + queryPaths.get(qi)
                                + " expected=" + expectedBodies.get(qi) + " actual=" + resp.body());
                    }
                    completed.incrementAndGet();
                    if (inMigration) {
                        queriesDuringMigration.incrementAndGet();
                    }
                } catch (Exception e) {
                    errors.add("port=" + target.httpPort() + " path=" + queryPaths.get(qi) + " ex=" + e);
                }
                i++;
            }
        }, "design-b-migration-querier");
        querier.start();

        try {
            await("initial queries running", () -> completed.get() >= 10);

            // Start a third worker to trigger partition migration across the cluster.
            Worker c = start("wc");

            // The newly joined worker must also be ready and answer identically (index.visible sync fill-up).
            HttpResponse<String> readyC = CLIENT.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + c.httpPort() + "/health/ready"))
                            .timeout(Duration.ofSeconds(5)).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, readyC.statusCode(), "newly joined worker ready: " + readyC.body());
            for (int qi = 0; qi < queryPaths.size(); qi++) {
                HttpResponse<String> resp = CLIENT.send(
                        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + c.httpPort() + queryPaths.get(qi)))
                                .timeout(Duration.ofSeconds(10)).build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, resp.statusCode(), "query on new worker: " + resp.body());
                assertEquals(expectedBodies.get(qi), resp.body(), "new worker body for " + queryPaths.get(qi));
            }

            await("3-member cluster safe after migration", () ->
                    a.hazelcast().getCluster().getMembers().size() == 3
                            && b.hazelcast().getCluster().getMembers().size() == 3
                            && c.hazelcast().getCluster().getMembers().size() == 3
                            && a.hazelcast().getPartitionService().isClusterSafe()
                            && b.hazelcast().getPartitionService().isClusterSafe()
                            && c.hazelcast().getPartitionService().isClusterSafe());

            // Also kill the third worker (simulating fault-time rebalancing) while queries keep running.
            c.hazelcast().getLifecycleService().terminate();
            await("2-member cluster safe after crash", () ->
                    a.hazelcast().getCluster().getMembers().size() == 2
                            && b.hazelcast().getCluster().getMembers().size() == 2
                            && a.hazelcast().getPartitionService().isClusterSafe()
                            && b.hazelcast().getPartitionService().isClusterSafe());

            int afterSafe = completed.get();
            await("additional queries after migration", () -> completed.get() >= afterSafe + 10);
        } finally {
            stop.set(true);
            querier.join(10_000);
        }

        assertTrue(migrationsCompleted.get() > 0, "expected partition migrations to occur during test");
        assertTrue(queriesDuringMigration.get() > 0,
                "expected queries to execute during active migration/unsafe window, got " + queriesDuringMigration.get()
                        + " (total completed=" + completed.get() + ", migrations=" + migrationsCompleted.get() + ")");
        assertTrue(completed.get() >= 20, "expected continuous queries during migration, got " + completed.get());
        assertEquals(List.of(), errors, "expected 0 HTTP/exception errors during migration");
        assertEquals(List.of(), mismatches, "expected 0 different search answers during migration");
        assertEquals(List.of(), notReady, "expected /health/ready to stay 200 on surviving workers during migration");
    }

    private static String toSearchPath(SearchRequest r) {
        StringBuilder sb = new StringBuilder("/search?q=")
                .append(URLEncoder.encode(r.query(), StandardCharsets.UTF_8));
        if (r.author() != null) {
            sb.append("&author=").append(URLEncoder.encode(r.author(), StandardCharsets.UTF_8));
        }
        if (r.language() != null) {
            sb.append("&language=").append(URLEncoder.encode(r.language(), StandardCharsets.UTF_8));
        }
        if (r.year() != null) {
            sb.append("&year=").append(r.year());
        }
        sb.append("&offset=").append(r.offset()).append("&limit=").append(r.limit());
        return sb.toString();
    }

    // ---------------------------------------------------------------- queries

    /** Stage 1 query sets plus queries built from the golden books, with and without filters. */
    private static List<SearchRequest> requests() throws IOException {
        List<SearchRequest> out = new ArrayList<>();
        for (String file : List.of("single.txt", "and2.txt", "and3.txt", "absent.txt")) {
            Files.readAllLines(SPEC.resolve("queries").resolve(file)).stream()
                    .map(String::strip).filter(s -> !s.isEmpty() && !s.startsWith("#")).limit(25)
                    .forEach(q -> out.add(SearchRequest.parse(q, null, null, null, null, "100")));
        }
        List<IndexedBook> books = goldenBooks();
        for (IndexedBook b : books.subList(0, 5)) {
            List<String> top = topTerms(b, 6);
            out.add(SearchRequest.parse(top.get(0), null, null, null, null, "100"));
            out.add(SearchRequest.parse(top.get(1) + " " + top.get(2), null, null, null, "0", "3"));
            out.add(SearchRequest.parse(top.get(3) + " " + top.get(4) + " " + top.get(5), null, null, null, "1", "100"));
            out.add(SearchRequest.parse(top.get(0), null, "en", null, null, "100"));
            if (b.metadata().author() != null) {
                String author = b.metadata().author();
                out.add(SearchRequest.parse(top.get(0), author.substring(0, Math.min(4, author.length())).toUpperCase(),
                        null, null, null, "100"));
            }
            if (b.metadata().releaseYear() != null) {
                out.add(SearchRequest.parse(top.get(1), null, null, String.valueOf(b.metadata().releaseYear()), null, "100"));
            }
        }
        out.add(SearchRequest.parse("the of and", null, null, null, null, "100"));   // only stop words
        return out;
    }

    private static List<String> topTerms(IndexedBook b, int n) {
        Set<String> terms = new LinkedHashSet<>();
        b.postings().entrySet().stream()
                .sorted(Comparator.comparingInt((Map.Entry<String, int[]> e) -> -e.getValue().length)
                        .thenComparing(Map.Entry::getKey))
                .limit(n).forEach(e -> terms.add(e.getKey()));
        return new ArrayList<>(terms);
    }
}
