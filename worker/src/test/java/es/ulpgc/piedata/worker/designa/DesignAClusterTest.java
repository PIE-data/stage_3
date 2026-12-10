package es.ulpgc.piedata.worker.designa;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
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
import es.ulpgc.piedata.worker.coord.TaskType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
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
import java.util.function.BooleanSupplier;
import java.util.zip.GZIPInputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DesignAClusterTest {

    private static final HttpClient CLIENT = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private static final Path SPEC = Files.isDirectory(Path.of("..", "spec")) ? Path.of("..", "spec") : Path.of("spec");

    @TempDir
    Path dir;

    private final List<Worker> workers = new ArrayList<>();
    private final String cluster = "design-a-test-" + ProcessHandle.current().pid() + "-" + System.nanoTime();

    @AfterEach
    void stopAll() {
        workers.forEach(Worker::close);
        workers.clear();
    }

    @Test
    void goldenTwentyCanonicalExportAndQueriesMatchStage2AcrossTwoNodes() throws Exception {
        Worker pc1 = startWorker("lab-pc-01", "wa", "index,search", 5, 0);
        Worker pc2 = startWorker("lab-pc-02", "wb", "index,search", 5, 0);
        awaitClusterSafe(List.of(pc1, pc2));

        List<Long> ids = goldenIds();
        for (long id : ids) {
            pc1.coordination().storeDocumentAndQueueIndex(
                    Document.of(id, goldenHeader(id), new String(goldenBody(id), StandardCharsets.UTF_8), "lab-pc-01", "wa"),
                    "job-golden-a");
        }

        await("all 20 index tasks DONE", () -> pc1.coordination().tasks().summary("job-golden-a")
                .getOrDefault("index", Map.of()).getOrDefault(Task.DONE, 0L) == ids.size());

        DesignACoordinator coord = new DesignACoordinator(pc1.hazelcast());
        long publishedVersion = coord.publishedVersion();
        assertTrue(publishedVersion >= 2L, "batching 20 books with batch size 5 produces multiple deltas");

        await("both search nodes ready and caught up to published version", () ->
                httpStatus(pc1, "/health/ready") == 200
                        && httpStatus(pc2, "/health/ready") == 200
                        && localVersionOf(pc1) == publishedVersion
                        && localVersionOf(pc2) == publishedVersion);

        await("all applied deltas compacted once every search node applied them", () ->
                coord.bufferedDeltaCount() == 0 && coord.compactedVersion() == publishedVersion);

        String expectedSha = expectedCanonicalSha256();
        assertEquals(expectedSha, fetchExportSha256(pc1));
        assertEquals(expectedSha, fetchExportSha256(pc2));

        try (Datamart dm1 = Datamart.open(Datamart.defaultFile(dir.resolve("wa")));
             Datamart dm2 = Datamart.open(Datamart.defaultFile(dir.resolve("wb")))) {
            assertEquals(0L, dm1.inconsistentTerms());
            assertEquals(0L, dm2.inconsistentTerms());
            assertEquals(publishedVersion, dm1.appliedVersion());
            assertEquals(publishedVersion, dm2.appliedVersion());
        }

        Path stage2OracleDir = dir.resolve("stage2-oracle");
        try (Datamart oracleDm = Datamart.open(Datamart.defaultFile(stage2OracleDir))) {
            oracleDm.writeAll(goldenBooks());
        }
        SearchService oracle = new SearchService(stage2OracleDir);

        int nonEmptyAnswers = 0;
        for (SearchRequest req : buildQuerySuite()) {
            String expectedJson = Json.write(oracle.search(req));
            HttpResponse<String> resp1 = sendSearch(pc1, req);
            HttpResponse<String> resp2 = sendSearch(pc2, req);

            assertEquals(200, resp1.statusCode(), resp1.body());
            assertEquals(200, resp2.statusCode(), resp2.body());
            assertEquals(expectedJson, resp1.body(), "pc1 answer mismatch for q=" + req.query());
            assertEquals(expectedJson, resp2.body(), "pc2 answer mismatch for q=" + req.query());
            assertEquals(String.valueOf(publishedVersion),
                    resp1.headers().firstValue(LocalSearchRole.INDEX_VERSION_HEADER).orElseThrow());
            assertEquals(String.valueOf(publishedVersion),
                    resp2.headers().firstValue(LocalSearchRole.INDEX_VERSION_HEADER).orElseThrow());

            if (oracle.search(req).total() > 0) {
                nonEmptyAnswers++;
            }
        }
        assertTrue(nonEmptyAnswers >= 20);

        HttpResponse<String> filters1 = get(pc1, "/search/filters");
        HttpResponse<String> filters2 = get(pc2, "/search/filters");
        assertEquals(200, filters1.statusCode());
        assertEquals(filters1.body(), filters2.body());

        long sampleBookId = ids.get(0);
        HttpResponse<String> bookResp = get(pc2, "/books/" + sampleBookId);
        assertEquals(200, bookResp.statusCode(), bookResp.body());
        assertEquals(404, get(pc2, "/books/99999999").statusCode());
        assertEquals(400, get(pc2, "/books/not-a-number").statusCode());
        assertEquals(400, get(pc2, "/search?q=one&q=two").statusCode());

        JsonObject stats1 = getJson(pc1, "/internal/index/stats");
        JsonObject stats2 = getJson(pc2, "/internal/index/stats");
        assertEquals(publishedVersion, stats1.get("local_version").getAsLong());
        assertEquals(publishedVersion, stats2.get("local_version").getAsLong());
        assertTrue(stats1.get("disk_bytes").getAsLong() > 0L);
        assertTrue(stats2.get("disk_bytes").getAsLong() > 0L);
        assertTrue(stats1.get("deltas_applied").getAsLong() >= 1L);
        assertTrue(stats1.get("total_apply_ms").getAsLong() >= 0L);
        assertEquals(20L, stats1.get("books_indexed").getAsLong());

        JsonObject status1 = getJson(pc1, "/status");
        JsonObject searchRoleStatus = status1.getAsJsonObject("role_status")
                .getAsJsonObject("search")
                .getAsJsonObject("index");
        assertEquals(publishedVersion, searchRoleStatus.get("local_version").getAsLong());
        assertTrue(searchRoleStatus.get("disk_bytes").getAsLong() > 0L);
    }

    @Test
    void newAndRestartedSearchNodesBootstrapViaHttpSnapshotPlusRemainingDeltasWithoutManualCopy() throws Exception {
        Worker pc1 = startWorker("lab-pc-01", "w1", "index,search", 5, 0);
        Worker pc2 = startWorker("lab-pc-02", "w2", "search", 5, 0);
        awaitClusterSafe(List.of(pc1, pc2));

        List<Long> ids = goldenIds();
        List<Long> firstWave = ids.subList(0, 14);
        List<Long> secondWave = ids.subList(14, ids.size());

        for (long id : firstWave) {
            pc1.coordination().storeDocumentAndQueueIndex(
                    Document.of(id, goldenHeader(id), new String(goldenBody(id), StandardCharsets.UTF_8), "lab-pc-01", "w1"),
                    "job-wave-1");
        }

        DesignACoordinator coord = new DesignACoordinator(pc1.hazelcast());
        await("wave 1 indexed", () -> pc1.coordination().tasks().summary("job-wave-1")
                .getOrDefault("index", Map.of()).getOrDefault(Task.DONE, 0L) == firstWave.size());
        long wave1Version = coord.publishedVersion();
        assertTrue(wave1Version >= 2L);

        await("pc1 and pc2 applied wave 1 and compacted deltas", () ->
                localVersionOf(pc1) == wave1Version
                        && localVersionOf(pc2) == wave1Version
                        && coord.bufferedDeltaCount() == 0
                        && coord.compactedVersion() == wave1Version);

        pc2.close();
        workers.remove(pc2);
        await("pc1 sees pc2 leave cluster", () -> pc1.hazelcast().getCluster().getMembers().size() == 1);

        for (long id : secondWave.subList(0, 3)) {
            pc1.coordination().storeDocumentAndQueueIndex(
                    Document.of(id, goldenHeader(id), new String(goldenBody(id), StandardCharsets.UTF_8), "lab-pc-01", "w1"),
                    "job-wave-2a");
        }
        await("wave 2a indexed and compacted despite departed w2", () ->
                pc1.coordination().tasks().summary("job-wave-2a")
                        .getOrDefault("index", Map.of()).getOrDefault(Task.DONE, 0L) == 3
                        && localVersionOf(pc1) > wave1Version
                        && coord.bufferedDeltaCount() == 0);

        Worker pc3Fresh = startWorker("lab-pc-03", "w3-fresh", "search", 5, 0);
        Worker pc2Restarted = startWorkerWithDataDir("lab-pc-02", "w2-restarted", "search", 5, 0, dir.resolve("w2"));

        for (long id : secondWave.subList(3, secondWave.size())) {
            pc1.coordination().storeDocumentAndQueueIndex(
                    Document.of(id, goldenHeader(id), new String(goldenBody(id), StandardCharsets.UTF_8), "lab-pc-01", "w1"),
                    "job-wave-2b");
        }

        await("wave 2b indexed", () -> pc1.coordination().tasks().summary("job-wave-2b")
                .getOrDefault("index", Map.of()).getOrDefault(Task.DONE, 0L) == (secondWave.size() - 3));
        long finalVersion = coord.publishedVersion();

        await("fresh pc3 and restarted pc2 bootstrap via snapshot + remaining deltas and become READY", () ->
                httpStatus(pc1, "/health/ready") == 200
                        && httpStatus(pc3Fresh, "/health/ready") == 200
                        && httpStatus(pc2Restarted, "/health/ready") == 200
                        && localVersionOf(pc3Fresh) == finalVersion
                        && localVersionOf(pc2Restarted) == finalVersion);

        await("remaining deltas compacted after all 3 search nodes caught up", () ->
                coord.bufferedDeltaCount() == 0 && coord.compactedVersion() == finalVersion);

        JsonObject pc3Stats = getJson(pc3Fresh, "/internal/index/stats");
        JsonObject pc2Stats = getJson(pc2Restarted, "/internal/index/stats");
        assertTrue(pc3Stats.get("snapshots_installed").getAsLong() >= 1L, "fresh node bootstrapped via HTTP snapshot");
        assertTrue(pc2Stats.get("snapshots_installed").getAsLong() >= 1L, "stale restarted node bootstrapped via HTTP snapshot");
        assertEquals(20L, pc3Stats.get("books_indexed").getAsLong());
        assertEquals(20L, pc2Stats.get("books_indexed").getAsLong());

        String expectedSha = expectedCanonicalSha256();
        assertEquals(expectedSha, fetchExportSha256(pc1));
        assertEquals(expectedSha, fetchExportSha256(pc3Fresh));
        assertEquals(expectedSha, fetchExportSha256(pc2Restarted));

        for (SearchRequest req : buildQuerySuite().subList(0, 30)) {
            String answer1 = sendSearch(pc1, req).body();
            assertEquals(answer1, sendSearch(pc3Fresh, req).body());
            assertEquals(answer1, sendSearch(pc2Restarted, req).body());
        }
    }

    @Test
    void readinessRespectsLagAndCorruptedOrDuplicateBooksMaintainExactConsistency() throws Exception {
        Worker indexerNode = startWorker("lab-pc-01", "w-idx", "index", 2, 1);
        Worker searchNode = startWorker("lab-pc-02", "w-search", "search", 2, 1);
        awaitClusterSafe(List.of(indexerNode, searchNode));

        assertEquals(200, httpStatus(searchNode, "/health/ready"), "ready on empty cluster when published == 0");

        List<IndexedBook> books = goldenBooks();
        com.hazelcast.map.IMap<String, Long> manifest =
                indexerNode.hazelcast().getMap(DesignACoordinator.MANIFEST_MAP);
        com.hazelcast.map.IMap<Long, IndexDelta> deltas =
                indexerNode.hazelcast().getMap(DesignACoordinator.DELTAS_MAP);

        manifest.set(DesignACoordinator.PUBLISHED_KEY, 1L);
        assertEquals(503, httpStatus(searchNode, "/health/ready"),
                "unbootstrapped node at localVersion=0 must be 503 even when published=1 and maxLag=1");

        deltas.set(1L, IndexDelta.of(1L, List.of(books.get(0)), "lab-pc-01", "w-idx", System.currentTimeMillis()));
        await("searchNode synced v1 and ready", () ->
                localVersionOf(searchNode) == 1L && httpStatus(searchNode, "/health/ready") == 200);

        manifest.set(DesignACoordinator.PUBLISHED_KEY, 2L);
        assertEquals(200, httpStatus(searchNode, "/health/ready"),
                "localVersion=1 with published=2 is within maxLag=1");

        manifest.set(DesignACoordinator.PUBLISHED_KEY, 3L);
        assertEquals(503, httpStatus(searchNode, "/health/ready"),
                "localVersion=1 with published=3 exceeds maxLag=1");

        deltas.set(2L, IndexDelta.of(2L, List.of(books.get(0)), "lab-pc-01", "w-idx", System.currentTimeMillis()));
        deltas.set(3L, IndexDelta.of(3L, List.of(books.get(0)), "lab-pc-01", "w-idx", System.currentTimeMillis()));
        await("duplicate book deltas v2 and v3 applied and ready restored", () ->
                localVersionOf(searchNode) == 3L && httpStatus(searchNode, "/health/ready") == 200);

        try (Datamart checkDm = Datamart.open(Datamart.defaultFile(dir.resolve("w-search")))) {
            assertEquals(0L, checkDm.inconsistentTerms());
            assertEquals(1L, checkDm.stats().books());
        }

        Document corrupted = Document.of(90909L, "Title: Corrupted\n", "Original body.\n", "lab-pc-01", "w-idx");
        Field bodyField = Document.class.getDeclaredField("body");
        bodyField.setAccessible(true);
        bodyField.set(corrupted, "Tampered body text after checksum computation!\n");
        indexerNode.coordination().storeDocumentAndQueueIndex(corrupted, "job-corrupt");

        long validId = goldenIds().get(1);
        indexerNode.coordination().storeDocumentAndQueueIndex(
                Document.of(validId, goldenHeader(validId), new String(goldenBody(validId), StandardCharsets.UTF_8),
                        "lab-pc-01", "w-idx"),
                "job-corrupt");

        await("corrupted task FAILED permanently and valid sibling task DONE", () -> {
            Task bad = indexerNode.coordination().tasks().get(TaskType.INDEX, 90909L).orElseThrow();
            Task good = indexerNode.coordination().tasks().get(TaskType.INDEX, validId).orElseThrow();
            return Task.FAILED.equals(bad.getState()) && Task.DONE.equals(good.getState());
        });

        Task failedTask = indexerNode.coordination().tasks().get(TaskType.INDEX, 90909L).orElseThrow();
        assertEquals(1, failedTask.getAttempt());
        assertTrue(failedTask.getLastError().startsWith("CHECKSUM_MISMATCH:"));

        await("searchNode applied valid book in v4", () -> booksIndexedOf(searchNode) == 2L);
    }

    private Worker startWorker(String nodeId, String workerId, String roles, int batchSize, int maxLag) throws Exception {
        return startWorkerWithSyncInterval(nodeId, workerId, roles, batchSize, maxLag, 50, dir.resolve(workerId));
    }

    private Worker startWorkerWithDataDir(
            String nodeId,
            String workerId,
            String roles,
            int batchSize,
            int maxLag,
            Path dataDir
    ) throws Exception {
        return startWorkerWithSyncInterval(nodeId, workerId, roles, batchSize, maxLag, 50, dataDir);
    }

    private Worker startWorkerWithSyncInterval(
            String nodeId,
            String workerId,
            String roles,
            int batchSize,
            int maxLag,
            int syncMs,
            Path dataDir
    ) throws Exception {
        Map<String, String> env = new HashMap<>();
        env.put("WORKER_ROLES", roles);
        env.put("DESIGN", "A");
        env.put("NODE_ID", nodeId);
        env.put("WORKER_ID", workerId);
        env.put("SERVER_PORT", "0");
        env.put("SERVER_BIND", "127.0.0.1");
        env.put("ADVERTISE_HOST", "127.0.0.1");
        env.put("HZ_CLUSTER_NAME", cluster);
        env.put("HZ_PORT", "6501");
        env.put("HZ_MEMBERS", "127.0.0.1");
        env.put("HZ_JOIN_WAIT_S", "1");
        env.put("TASK_LEASE_MS", "5000");
        env.put("TASK_RENEW_MS", "1000");
        env.put("TASK_REAPER_INTERVAL_MS", "200");
        env.put("TASK_IDLE_POLL_MS", "40");
        env.put("INDEX_THREADS", "2");
        env.put("INDEX_MAX_LAG", String.valueOf(maxLag));
        env.put("INDEX_A_BATCH_SIZE", String.valueOf(batchSize));
        env.put("INDEX_A_BATCH_WAIT_MS", "15");
        env.put("INDEX_A_SYNC_MS", String.valueOf(syncMs));
        env.put("INDEX_A_CACHE_MB", "16");
        env.put("DATA_DIR", dataDir.toString());
        env.put("CORPUS_DIR", dir.toString());
        Worker worker = new Worker(WorkerConfig.from(AppConfig.load(WorkerConfig.DEFAULTS, env, new Properties()))).start();
        workers.add(worker);
        return worker;
    }

    private static void awaitClusterSafe(List<Worker> members) throws InterruptedException {
        await("cluster safe", () -> {
            for (Worker w : members) {
                if (w.hazelcast().getCluster().getMembers().size() < members.size()
                        || !w.hazelcast().getPartitionService().isClusterSafe()) {
                    return false;
                }
            }
            return true;
        });
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (true) {
            try {
                if (condition.getAsBoolean()) {
                    return;
                }
            } catch (RuntimeException ignored) {
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(60);
        }
    }

    private static long localVersionOf(Worker searchWorker) {
        try {
            return getJson(searchWorker, "/internal/index/stats").get("local_version").getAsLong();
        } catch (Exception e) {
            return -1L;
        }
    }

    private static long booksIndexedOf(Worker searchWorker) {
        try {
            return getJson(searchWorker, "/internal/index/stats").get("books_indexed").getAsLong();
        } catch (Exception e) {
            return -1L;
        }
    }

    private static int httpStatus(Worker worker, String path) {
        try {
            return get(worker, path).statusCode();
        } catch (Exception e) {
            return -1;
        }
    }

    private static HttpResponse<String> get(Worker worker, String path) throws Exception {
        return CLIENT.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + worker.httpPort() + path)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private static JsonObject getJson(Worker worker, String path) throws Exception {
        HttpResponse<String> resp = get(worker, path);
        assertEquals(200, resp.statusCode(), resp.body());
        return JsonParser.parseString(resp.body()).getAsJsonObject();
    }

    private static String fetchExportSha256(Worker searchWorker) throws Exception {
        HttpResponse<byte[]> resp = CLIENT.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + searchWorker.httpPort()
                        + LocalSearchRole.EXPORT_ROUTE)).GET().build(),
                HttpResponse.BodyHandlers.ofByteArray());
        assertEquals(200, resp.statusCode());
        return sha256Hex(resp.body());
    }

    private static HttpResponse<String> sendSearch(Worker worker, SearchRequest r) throws Exception {
        StringBuilder query = new StringBuilder("/search?q=" + URLEncoder.encode(r.query(), StandardCharsets.UTF_8));
        if (r.author() != null) {
            query.append("&author=").append(URLEncoder.encode(r.author(), StandardCharsets.UTF_8));
        }
        if (r.language() != null) {
            query.append("&language=").append(URLEncoder.encode(r.language(), StandardCharsets.UTF_8));
        }
        if (r.year() != null) {
            query.append("&year=").append(r.year());
        }
        query.append("&offset=").append(r.offset());
        query.append("&limit=").append(r.limit());
        return get(worker, query.toString());
    }

    private static List<Long> goldenIds() throws IOException {
        return Files.readAllLines(SPEC.resolve("golden").resolve("manifest_20.txt"), StandardCharsets.UTF_8).stream()
                .map(String::strip)
                .filter(s -> !s.isEmpty() && !s.startsWith("#"))
                .map(Long::parseLong)
                .sorted()
                .toList();
    }

    private static String goldenHeader(long id) throws IOException {
        return Files.readString(SPEC.resolve("golden").resolve("headers").resolve(id + ".header.txt"), StandardCharsets.UTF_8);
    }

    private static byte[] goldenBody(long id) {
        try (InputStream in = new GZIPInputStream(Files.newInputStream(
                SPEC.resolve("golden").resolve("bodies").resolve(id + ".body.txt.gz")))) {
            return in.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String expectedCanonicalSha256() throws IOException {
        return Files.readString(SPEC.resolve("golden").resolve("expected.sha256"), StandardCharsets.UTF_8)
                .strip()
                .split("\\s+")[0];
    }

    private static String sha256Hex(byte[] data) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
    }

    private static List<IndexedBook> goldenBooks() throws IOException {
        BookIndexer indexer = BookIndexer.standard();
        List<IndexedBook> books = new ArrayList<>();
        for (long id : goldenIds()) {
            books.add(indexer.index(
                    id,
                    goldenHeader(id),
                    goldenBody(id),
                    "datalake/" + id + ".header.txt",
                    "datalake/" + id + ".body.txt",
                    "2026-10-01T00:00:00Z"));
        }
        return books;
    }

    private static List<SearchRequest> buildQuerySuite() throws IOException {
        List<SearchRequest> out = new ArrayList<>();
        for (String file : List.of("single.txt", "and2.txt", "and3.txt", "absent.txt")) {
            Files.readAllLines(SPEC.resolve("queries").resolve(file), StandardCharsets.UTF_8).stream()
                    .map(String::strip)
                    .filter(s -> !s.isEmpty() && !s.startsWith("#"))
                    .limit(25)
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
                out.add(SearchRequest.parse(
                        top.get(0),
                        author.substring(0, Math.min(4, author.length())).toUpperCase(),
                        null,
                        null,
                        null,
                        "100"));
            }
            if (b.metadata().releaseYear() != null) {
                out.add(SearchRequest.parse(top.get(1), null, null, String.valueOf(b.metadata().releaseYear()), null, "100"));
            }
        }
        out.add(SearchRequest.parse("the of and", null, null, null, null, "100"));
        return out;
    }

    private static List<String> topTerms(IndexedBook b, int n) {
        Set<String> terms = new LinkedHashSet<>();
        b.postings().entrySet().stream()
                .sorted(Comparator.comparingInt((Map.Entry<String, int[]> e) -> -e.getValue().length)
                        .thenComparing(Map.Entry::getKey))
                .limit(n)
                .forEach(e -> terms.add(e.getKey()));
        return new ArrayList<>(terms);
    }
}
