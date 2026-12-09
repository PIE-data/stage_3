package es.ulpgc.piedata.worker.crawl;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import es.ulpgc.piedata.common.config.AppConfig;
import es.ulpgc.piedata.common.datalake.HashLayout;
import es.ulpgc.piedata.common.datamart.BookIndexer;
import es.ulpgc.piedata.common.datamart.CanonicalExport;
import es.ulpgc.piedata.common.datamart.IndexedBook;
import es.ulpgc.piedata.worker.Worker;
import es.ulpgc.piedata.worker.WorkerConfig;
import es.ulpgc.piedata.worker.coord.Document;
import es.ulpgc.piedata.worker.coord.Task;
import es.ulpgc.piedata.worker.coord.TaskType;
import es.ulpgc.piedata.worker.roles.Role;
import es.ulpgc.piedata.worker.roles.RoleRunner;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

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
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.LongStream;
import java.util.zip.GZIPInputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CrawlClusterTest {

    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private static final Path SPEC = Files.isDirectory(Path.of("..", "spec")) ? Path.of("..", "spec") : Path.of("spec");

    @TempDir
    Path tempDir;

    private final List<Worker> workers = new ArrayList<>();
    private final String clusterName = "crawl-cluster-test-" + ProcessHandle.current().pid() + "-" + System.nanoTime();

    @AfterEach
    void stopAllWorkers() {
        workers.forEach(Worker::close);
        workers.clear();
    }

    @Test
    void goldenTwentyStoredByteIdenticalAcrossTwoNodesWithoutDuplicateDownloads() throws Exception {
        try (LocalCorpusMirrorServer mirror = new LocalCorpusMirrorServer()) {
            mirror.serveGoldenBooks(SPEC);

            Worker nodeAndrea = startCrawlerWorker("node-andrea", "wa", mirror.baseUrl(), 2);
            Worker nodeIvan = startCrawlerWorker("node-ivan", "wb", mirror.baseUrl(), 2);
            awaitClusterSafe(List.of(nodeAndrea, nodeIvan));

            Path goldenManifest = SPEC.resolve("golden").resolve("manifest_20.txt").toAbsolutePath();
            JsonObject submittedJob = postJson(
                    "http://127.0.0.1:" + nodeAndrea.httpPort() + "/admin/jobs?manifest="
                            + URLEncoder.encode(goldenManifest.toString(), StandardCharsets.UTF_8),
                    201);
            String jobId = submittedJob.get("job_id").getAsString();
            List<Long> goldenIds = readGoldenIds();
            assertEquals(goldenIds.size(), submittedJob.get("created").getAsInt());

            awaitCondition("golden 20 crawl completion", Duration.ofSeconds(30), () ->
                    fetchMetrics(nodeIvan, jobId).get("completed").getAsBoolean());

            assertEquals(goldenIds.size(), mirror.totalRequests());
            assertEquals(Set.of(), mirror.duplicateBookIds());

            BookIndexer indexer = BookIndexer.standard();
            List<IndexedBook> indexedFromCluster = new ArrayList<>();

            for (long bookId : goldenIds) {
                assertEquals(1, mirror.requestCount(bookId));

                String expectedHeader = readGoldenHeader(bookId);
                byte[] expectedBodyBytes = readGoldenBodyBytes(bookId);
                String expectedBody = new String(expectedBodyBytes, StandardCharsets.UTF_8);

                Document fromAndrea = nodeAndrea.coordination().documents().get(bookId).orElseThrow();
                Document fromIvan = nodeIvan.coordination().documents().get(bookId).orElseThrow();
                assertTrue(fromAndrea.verify());
                assertTrue(fromIvan.verify());

                assertEquals(Document.sha256(expectedHeader), fromAndrea.getHeaderSha256());
                assertEquals(Document.sha256(expectedBody), fromAndrea.getBodySha256());
                assertEquals(expectedHeader, fromIvan.getHeader());
                assertEquals(expectedBody, fromIvan.getBody());

                Worker otherNodeWorker = "node-andrea".equals(fromAndrea.getCrawledByNode()) ? nodeIvan : nodeAndrea;
                JsonObject adminDoc = getJson(
                        "http://127.0.0.1:" + otherNodeWorker.httpPort() + "/admin/documents/" + bookId,
                        200);
                assertTrue(adminDoc.get("checksums_valid").getAsBoolean());
                assertEquals(fromAndrea.getHeaderSha256(), adminDoc.get("header_sha256").getAsString());
                assertEquals(fromAndrea.getBodySha256(), adminDoc.get("body_sha256").getAsString());

                Path ownerDataDir = tempDir.resolve(fromAndrea.getCrawledByWorker());
                assertTrue(Files.exists(ownerDataDir.resolve(HashLayout.headerPath(bookId))));
                assertTrue(Files.exists(ownerDataDir.resolve(HashLayout.bodyPath(bookId))));

                Task indexTask = nodeIvan.coordination().tasks().get(TaskType.INDEX, bookId).orElseThrow();
                assertEquals(Task.PENDING, indexTask.getState());

                indexedFromCluster.add(indexer.index(
                        bookId,
                        fromIvan.getHeader(),
                        fromIvan.getBody().getBytes(StandardCharsets.UTF_8),
                        HashLayout.headerPath(bookId),
                        HashLayout.bodyPath(bookId),
                        Instant.ofEpochMilli(fromIvan.getStoredAtMs()).truncatedTo(ChronoUnit.SECONDS).toString()));
            }

            String actualCanonicalSha256 = sha256Hex(CanonicalExport.of(indexedFromCluster));
            assertEquals(readExpectedCanonicalSha256(), actualCanonicalSha256);

            Path metricsFile = metricsOutputDir().resolve("golden20-crawl-metrics.json");
            crawlRoleOf(nodeAndrea).metrics().writeClusterReportJson(
                    metricsFile, nodeAndrea.hazelcast(), nodeAndrea.coordination(), jobId);
            assertTrue(Files.exists(metricsFile));

            JsonObject persistedMetrics = JsonParser.parseString(
                    Files.readString(metricsFile, StandardCharsets.UTF_8)).getAsJsonObject();
            assertTrue(persistedMetrics.get("completed").getAsBoolean());
            assertNotNull(persistedMetrics.get("completed_at").getAsString());
            assertEquals(20, persistedMetrics.get("stored_documents").getAsInt());
            assertEquals(20, persistedMetrics.get("verified_documents").getAsInt());
            assertEquals(0, persistedMetrics.get("corrupted_documents").getAsInt());
            assertTrue(persistedMetrics.get("cluster_docs_per_second").getAsDouble() > 0.0);

            JsonObject perNode = persistedMetrics.getAsJsonObject("per_node");
            long summedNodeDocs = perNode.entrySet().stream()
                    .mapToLong(e -> e.getValue().getAsJsonObject().get("stored_documents").getAsLong())
                    .sum();
            assertEquals(20L, summedNodeDocs);
        }
    }

    @Test
    void crawlerKilledHalfwayIsReplacedWithoutLosingBooks() throws Exception {
        try (LocalCorpusMirrorServer mirror = new LocalCorpusMirrorServer()) {
            List<Long> bookIds = LongStream.rangeClosed(1001L, 1024L).boxed().toList();
            for (long bookId : bookIds) {
                mirror.serveSyntheticGutenbergBook(
                        bookId,
                        "Distributed Corpus Book " + bookId,
                        "Author " + bookId,
                        "English",
                        "Chapter one of distributed crawling verification book " + bookId + ".");
            }

            CountDownLatch threeConcurrentInFlight = new CountDownLatch(3);
            CountDownLatch releaseBlockedDownloads = new CountDownLatch(1);
            mirror.installConcurrencyGateAfter(8, threeConcurrentInFlight, releaseBlockedDownloads);

            Worker wa = startCrawlerWorker("node-andrea", "wa-crash", mirror.baseUrl(), 2);
            Worker wb = startCrawlerWorker("node-ivan", "wb-survivor", mirror.baseUrl(), 2);
            awaitClusterSafe(List.of(wa, wb));

            Path manifestFile = tempDir.resolve("manifest_24.txt");
            Files.write(manifestFile, bookIds.stream().map(String::valueOf).toList(), StandardCharsets.UTF_8);
            JsonObject jobJson = postJson(
                    "http://127.0.0.1:" + wb.httpPort() + "/admin/jobs?manifest=" + manifestFile,
                    201);
            String jobId = jobJson.get("job_id").getAsString();

            assertTrue(threeConcurrentInFlight.await(20, TimeUnit.SECONDS));

            Set<Long> storedBeforeKill = new HashSet<>();
            for (long bookId : bookIds) {
                if (wb.coordination().documents().contains(bookId)) {
                    storedBeforeKill.add(bookId);
                }
            }
            assertFalse(storedBeforeKill.isEmpty());

            wa.hazelcast().getLifecycleService().terminate();
            Worker waReplacement = startCrawlerWorker("node-andrea", "wa-replacement", mirror.baseUrl(), 2);
            releaseBlockedDownloads.countDown();

            awaitCondition("all 24 books crawled after crash and replacement", Duration.ofSeconds(40), () ->
                    fetchMetrics(wb, jobId).get("completed").getAsBoolean());

            JsonObject finalMetrics = fetchMetrics(waReplacement, jobId);
            assertEquals(24, finalMetrics.get("done_tasks").getAsInt());
            assertEquals(0, finalMetrics.get("failed_tasks").getAsInt());
            assertEquals(24, finalMetrics.get("stored_documents").getAsInt());
            assertEquals(24, finalMetrics.get("verified_documents").getAsInt());
            assertTrue(finalMetrics.get("retried_tasks").getAsInt() >= 1);

            for (long bookId : storedBeforeKill) {
                assertEquals(1, mirror.requestCount(bookId));
            }
            for (long bookId : bookIds) {
                Document onSurvivor = wb.coordination().documents().get(bookId).orElseThrow();
                Document onReplacement = waReplacement.coordination().documents().get(bookId).orElseThrow();
                assertTrue(onSurvivor.verify());
                assertTrue(onReplacement.verify());
                assertEquals(onSurvivor.getBodySha256(), onReplacement.getBodySha256());
                assertTrue(wb.coordination().tasks().get(TaskType.INDEX, bookId).isPresent());
            }

            Path metricsFile = metricsOutputDir().resolve("failover-crawl-metrics.json");
            crawlRoleOf(waReplacement).metrics().writeClusterReportJson(
                    metricsFile, waReplacement.hazelcast(), waReplacement.coordination(), jobId);
            assertTrue(Files.exists(metricsFile));
        }
    }

    @Test
    void permanentAndTaskLevelTransientFailuresAreRecordedInMetricsAndAdminRoutes() throws Exception {
        try (LocalCorpusMirrorServer mirror = new LocalCorpusMirrorServer()) {
            mirror.serveSyntheticGutenbergBook(2001L, "Valid Book", "Ada Lovelace", "English", "Analytical engine notes.");
            mirror.serveRawText(2003L, "Corrupted source text with no start or end markers.");
            String validAfterRetries = "The Project Gutenberg eBook of Eventually Available\n\n"
                    + "Title: Eventually Available\n"
                    + "Author: Grace Hopper\n"
                    + "Language: English\n\n"
                    + "*** START OF THE PROJECT GUTENBERG EBOOK EVENTUALLY AVAILABLE ***\n\n"
                    + "Recovered on second task attempt.\n\n"
                    + "*** END OF THE PROJECT GUTENBERG EBOOK EVENTUALLY AVAILABLE ***\n";
            mirror.serveTransientFailuresThenBook(2004L, 4, 503, validAfterRetries);

            Worker wa = startCrawlerWorker("node-andrea", "wa-err", mirror.baseUrl(), 2);
            Worker wb = startCrawlerWorker("node-ivan", "wb-err", mirror.baseUrl(), 2);
            awaitClusterSafe(List.of(wa, wb));

            Path manifestFile = tempDir.resolve("manifest_mixed.txt");
            Files.write(manifestFile, List.of("2001", "2002", "2003", "2004"), StandardCharsets.UTF_8);
            JsonObject jobJson = postJson(
                    "http://127.0.0.1:" + wa.httpPort() + "/admin/jobs?manifest=" + manifestFile,
                    201);
            String jobId = jobJson.get("job_id").getAsString();

            awaitCondition("mixed job explicit completion", Duration.ofSeconds(30), () ->
                    fetchMetrics(wa, jobId).get("completed").getAsBoolean());

            Task missingBookTask = wa.coordination().tasks().get(TaskType.CRAWL, 2002L).orElseThrow();
            assertEquals(Task.FAILED, missingBookTask.getState());
            assertEquals(1, missingBookTask.getAttempt());
            assertTrue(missingBookTask.getLastError().startsWith("NOT_FOUND:"));
            assertEquals(1, mirror.requestCount(2002L));
            assertFalse(wa.coordination().documents().contains(2002L));
            assertTrue(wa.coordination().tasks().get(TaskType.INDEX, 2002L).isEmpty());

            Task noMarkersTask = wa.coordination().tasks().get(TaskType.CRAWL, 2003L).orElseThrow();
            assertEquals(Task.FAILED, noMarkersTask.getState());
            assertEquals(1, noMarkersTask.getAttempt());
            assertTrue(noMarkersTask.getLastError().startsWith("NO_MARKERS:"));
            assertEquals(1, mirror.requestCount(2003L));
            assertFalse(wa.coordination().documents().contains(2003L));
            assertTrue(wa.coordination().tasks().get(TaskType.INDEX, 2003L).isEmpty());

            Task retriedTask = wa.coordination().tasks().get(TaskType.CRAWL, 2004L).orElseThrow();
            assertEquals(Task.DONE, retriedTask.getState());
            assertEquals(2, retriedTask.getAttempt());
            assertTrue(wb.coordination().documents().get(2004L).orElseThrow().verify());
            assertTrue(wb.coordination().tasks().get(TaskType.INDEX, 2004L).isPresent());

            getJson("http://127.0.0.1:" + wa.httpPort() + "/admin/crawl/metrics?job_id=missing-job", 404);
            getJson("http://127.0.0.1:" + wa.httpPort() + "/admin/crawl/metrics?job_id=a&job_id=b", 400);

            Path metricsFile = metricsOutputDir().resolve("failures-and-retries-crawl-metrics.json");
            crawlRoleOf(wa).metrics().writeClusterReportJson(
                    metricsFile, wa.hazelcast(), wa.coordination(), jobId);

            JsonObject report = JsonParser.parseString(
                    Files.readString(metricsFile, StandardCharsets.UTF_8)).getAsJsonObject();
            assertEquals(2, report.get("done_tasks").getAsInt());
            assertEquals(2, report.get("failed_tasks").getAsInt());
            assertEquals(2, report.get("stored_documents").getAsInt());
            JsonObject reasons = report.getAsJsonObject("failure_reasons");
            assertEquals(1, reasons.get("NOT_FOUND").getAsInt());
            assertEquals(1, reasons.get("NO_MARKERS").getAsInt());
        }
    }

    private Worker startCrawlerWorker(String nodeId, String workerId, String mirrorUrl, int crawlThreads) throws Exception {
        Map<String, String> env = new HashMap<>();
        env.put("WORKER_ROLES", "crawl");
        env.put("NODE_ID", nodeId);
        env.put("WORKER_ID", workerId);
        env.put("SERVER_PORT", "0");
        env.put("SERVER_BIND", "127.0.0.1");
        env.put("ADVERTISE_HOST", "127.0.0.1");
        env.put("HZ_CLUSTER_NAME", clusterName);
        env.put("HZ_PORT", "6301");
        env.put("HZ_MEMBERS", "127.0.0.1");
        env.put("HZ_JOIN_WAIT_S", "1");
        env.put("TASK_LEASE_MS", "1500");
        env.put("TASK_RENEW_MS", "300");
        env.put("TASK_REAPER_INTERVAL_MS", "200");
        env.put("TASK_IDLE_POLL_MS", "50");
        env.put("CRAWL_SOURCE_URL", mirrorUrl);
        env.put("CRAWL_THREADS", String.valueOf(crawlThreads));
        env.put("CRAWL_CONNECT_TIMEOUT_MS", "3000");
        env.put("DATA_DIR", tempDir.resolve(workerId).toString());
        env.put("CORPUS_DIR", tempDir.toString());

        WorkerConfig config = WorkerConfig.from(AppConfig.load(WorkerConfig.DEFAULTS, env, new Properties()));
        Worker worker = new Worker(config).start();
        workers.add(worker);
        return worker;
    }

    private static CrawlRole crawlRoleOf(Worker worker) {
        for (RoleRunner roleRunner : worker.roles()) {
            if (roleRunner.role() == Role.CRAWL && roleRunner instanceof CrawlRole crawlRole) {
                return crawlRole;
            }
        }
        throw new IllegalStateException("worker does not run CrawlRole");
    }

    private static void awaitClusterSafe(List<Worker> clusterWorkers) throws InterruptedException {
        awaitCondition("cluster safe across members", Duration.ofSeconds(30), () -> {
            for (Worker w : clusterWorkers) {
                if (w.hazelcast().getCluster().getMembers().size() < clusterWorkers.size()
                        || !w.hazelcast().getPartitionService().isClusterSafe()) {
                    return false;
                }
            }
            return true;
        });
    }

    private static void awaitCondition(String description, Duration timeout, BooleanSupplier condition)
            throws InterruptedException {
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        while (true) {
            try {
                if (condition.getAsBoolean()) {
                    return;
                }
            } catch (RuntimeException ignored) {
            }
            if (System.nanoTime() > deadlineNanos) {
                throw new AssertionError("timed out waiting for " + description);
            }
            Thread.sleep(60);
        }
    }

    private static JsonObject fetchMetrics(Worker worker, String jobId) {
        try {
            return getJson("http://127.0.0.1:" + worker.httpPort() + "/admin/crawl/metrics?job_id=" + jobId, 200);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static JsonObject getJson(String url, int expectedStatus) throws Exception {
        HttpResponse<String> response = HTTP.send(
                HttpRequest.newBuilder(URI.create(url)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(expectedStatus, response.statusCode(), response.body());
        return JsonParser.parseString(response.body()).getAsJsonObject();
    }

    private static JsonObject postJson(String url, int expectedStatus) throws Exception {
        HttpResponse<String> response = HTTP.send(
                HttpRequest.newBuilder(URI.create(url)).POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(expectedStatus, response.statusCode(), response.body());
        return JsonParser.parseString(response.body()).getAsJsonObject();
    }

    private static Path metricsOutputDir() {
        String configured = System.getProperty(
                "crawl.metrics.dir",
                System.getenv().getOrDefault("CRAWL_METRICS_DIR", "target/crawl-metrics"));
        return Path.of(configured);
    }

    private static List<Long> readGoldenIds() throws IOException {
        List<Long> ids = new ArrayList<>();
        for (String line : Files.readAllLines(SPEC.resolve("golden").resolve("manifest_20.txt"), StandardCharsets.UTF_8)) {
            String trimmed = line.strip();
            if (!trimmed.isEmpty() && !trimmed.startsWith("#")) {
                ids.add(Long.parseLong(trimmed));
            }
        }
        Collections.sort(ids);
        return ids;
    }

    private static String readGoldenHeader(long bookId) throws IOException {
        return Files.readString(
                SPEC.resolve("golden").resolve("headers").resolve(bookId + ".header.txt"),
                StandardCharsets.UTF_8);
    }

    private static byte[] readGoldenBodyBytes(long bookId) {
        Path gzPath = SPEC.resolve("golden").resolve("bodies").resolve(bookId + ".body.txt.gz");
        try (InputStream in = new GZIPInputStream(Files.newInputStream(gzPath))) {
            return in.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String readExpectedCanonicalSha256() throws IOException {
        return Files.readString(SPEC.resolve("golden").resolve("expected.sha256"), StandardCharsets.UTF_8)
                .strip()
                .split("\\s+")[0];
    }

    private static String sha256Hex(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }
}
