package es.ulpgc.piedata.worker.crawl;

import es.ulpgc.piedata.common.config.AppConfig;
import es.ulpgc.piedata.common.config.ConfigException;
import es.ulpgc.piedata.common.datalake.HashLayout;
import es.ulpgc.piedata.common.metadata.BookMetadata;
import es.ulpgc.piedata.common.metadata.HeaderParser;
import es.ulpgc.piedata.ingestion.download.GutenbergDownloader;
import es.ulpgc.piedata.ingestion.split.BookSplitter;
import es.ulpgc.piedata.worker.Worker;
import es.ulpgc.piedata.worker.WorkerConfig;
import es.ulpgc.piedata.worker.WorkerContext;
import es.ulpgc.piedata.worker.coord.Document;
import es.ulpgc.piedata.worker.coord.PermanentTaskException;
import es.ulpgc.piedata.worker.coord.Task;
import es.ulpgc.piedata.worker.coord.TaskType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CrawlTaskHandlerTest {

    @TempDir
    Path tempDir;

    private final List<Worker> activeWorkers = new ArrayList<>();

    @AfterEach
    void tearDown() {
        activeWorkers.forEach(Worker::close);
        activeWorkers.clear();
    }

    @Test
    void rejectsInvalidCrawlRoleConfiguration() throws Exception {
        Worker hostWorker = startPassiveWorker("cfg-host");

        assertInvalidConfig(hostWorker, Map.of("crawl.source.url", "   "));
        assertInvalidConfig(hostWorker, Map.of("crawl.source.url", "ftp://mirror.example.org"));
        assertInvalidConfig(hostWorker, Map.of("crawl.source.url", "http://[::1"));
        assertInvalidConfig(hostWorker, Map.of("crawl.threads", "0"));
        assertInvalidConfig(hostWorker, Map.of("crawl.threads", "-3"));
        assertInvalidConfig(hostWorker, Map.of("crawl.connect.timeout.ms", "0"));
    }

    @Test
    void permanentFailuresThrowImmediatelyWithoutExtraHttpRequests() throws Exception {
        try (LocalCorpusMirrorServer mirror = new LocalCorpusMirrorServer()) {
            mirror.serveRawText(999500L, "Plain text file without any Project Gutenberg start or end markers.");

            Worker worker = startPassiveWorker("perm-worker");
            CrawlMetrics metrics = new CrawlMetrics("node-test", "perm-worker", mirror.baseUrl(), 1);
            CrawlTaskHandler handler = new CrawlTaskHandler(
                    new GutenbergDownloader(mirror.baseUrl()),
                    new BookSplitter(),
                    worker.coordination(),
                    metrics,
                    "node-test",
                    "perm-worker");

            PermanentTaskException notFound = assertThrows(
                    PermanentTaskException.class,
                    () -> handler.handle(Task.pending(TaskType.CRAWL, 999404L, "job-perm", 1000L)));
            assertEquals(CrawlTaskHandler.FAILURE_NOT_FOUND, notFound.code());
            assertEquals(1, mirror.requestCount(999404L));
            assertFalse(worker.coordination().documents().contains(999404L));
            assertTrue(worker.coordination().tasks().get(TaskType.INDEX, 999404L).isEmpty());

            PermanentTaskException noMarkers = assertThrows(
                    PermanentTaskException.class,
                    () -> handler.handle(Task.pending(TaskType.CRAWL, 999500L, "job-perm", 1000L)));
            assertEquals(CrawlTaskHandler.FAILURE_NO_MARKERS, noMarkers.code());
            assertEquals(1, mirror.requestCount(999500L));
            assertFalse(worker.coordination().documents().contains(999500L));
            assertTrue(worker.coordination().tasks().get(TaskType.INDEX, 999500L).isEmpty());

            PermanentTaskException invalidId = assertThrows(
                    PermanentTaskException.class,
                    () -> handler.handle(Task.pending(TaskType.CRAWL, 0L, "job-perm", 1000L)));
            assertEquals(CrawlTaskHandler.FAILURE_INVALID_BOOK_ID, invalidId.code());
            assertEquals(2, mirror.totalRequests());

            Map<String, Object> snapshot = metrics.localSnapshot();
            assertEquals(3L, snapshot.get("permanent_failures"));
            assertEquals(0L, snapshot.get("transient_failures"));
            assertEquals(0L, snapshot.get("stored_documents"));
        }
    }

    @Test
    void skipsHttpDownloadWhenVerifiedDocumentAlreadyExistsInStore() throws Exception {
        try (LocalCorpusMirrorServer mirror = new LocalCorpusMirrorServer()) {
            mirror.serveSyntheticGutenbergBook(777L, "Should Never Be Downloaded", "Jane Doe", "English", "Body text.");

            Worker worker = startPassiveWorker("skip-worker");
            Document prestored = Document.of(
                    777L,
                    "Title: Prestored Book\nAuthor: Original Node\nLanguage: English\n",
                    "Original verified body.\n",
                    "node-original",
                    "worker-original");
            worker.coordination().documents().put(prestored);

            CrawlMetrics metrics = new CrawlMetrics("node-takeover", "skip-worker", mirror.baseUrl(), 1);
            CrawlTaskHandler handler = new CrawlTaskHandler(
                    new GutenbergDownloader(mirror.baseUrl()),
                    new BookSplitter(),
                    worker.coordination(),
                    metrics,
                    "node-takeover",
                    "skip-worker");

            handler.handle(Task.pending(TaskType.CRAWL, 777L, "job-skip", System.currentTimeMillis()));

            assertEquals(0, mirror.requestCount(777L));
            assertEquals(0, mirror.totalRequests());
            Document storedAfter = worker.coordination().documents().get(777L).orElseThrow();
            assertTrue(storedAfter.verify());
            assertEquals("node-original", storedAfter.getCrawledByNode());
            assertEquals("worker-original", storedAfter.getCrawledByWorker());
            assertTrue(worker.coordination().tasks().get(TaskType.INDEX, 777L).isPresent());
            assertTrue(Files.exists(tempDir.resolve("skip-worker").resolve(HashLayout.headerPath(777L))));
            assertTrue(Files.exists(tempDir.resolve("skip-worker").resolve(HashLayout.bodyPath(777L))));

            Map<String, Object> snapshot = metrics.localSnapshot();
            assertEquals(1L, snapshot.get("skipped_already_stored"));
            assertEquals(0L, snapshot.get("stored_documents"));
        }
    }

    @Test
    void recoversFromTransientHttpServerErrorAndStoresVerifiedDocument() throws Exception {
        try (LocalCorpusMirrorServer mirror = new LocalCorpusMirrorServer()) {
            String rawBook = "The Project Gutenberg eBook of Resilient Sea\n\n"
                    + "Title: Resilient Sea\n"
                    + "Author: Herman Melville\n"
                    + "Release date: May 12, 2005 [eBook #888]\n"
                    + "Language: English\n\n"
                    + "*** START OF THE PROJECT GUTENBERG EBOOK RESILIENT SEA ***\n\n"
                    + "Call me Ishmael across a transient storm.\n\n"
                    + "*** END OF THE PROJECT GUTENBERG EBOOK RESILIENT SEA ***\n";
            mirror.serveTransientFailuresThenBook(888L, 1, 503, rawBook);

            Worker worker = startPassiveWorker("retry-worker");
            CrawlMetrics metrics = new CrawlMetrics("node-retry", "retry-worker", mirror.baseUrl(), 1);
            CrawlTaskHandler handler = new CrawlTaskHandler(
                    new GutenbergDownloader(mirror.baseUrl()),
                    new BookSplitter(),
                    worker.coordination(),
                    metrics,
                    "node-retry",
                    "retry-worker");

            handler.handle(Task.pending(TaskType.CRAWL, 888L, "job-retry", System.currentTimeMillis()));

            assertEquals(2, mirror.requestCount(888L));
            Document stored = worker.coordination().documents().get(888L).orElseThrow();
            assertTrue(stored.verify());
            BookMetadata parsedMeta = HeaderParser.standard().parse(stored.getHeader());
            assertEquals("Resilient Sea", parsedMeta.title());
            assertEquals("Herman Melville", parsedMeta.author());
            assertEquals("en", parsedMeta.language());
            assertEquals(2005, parsedMeta.releaseYear());
            assertTrue(worker.coordination().tasks().get(TaskType.INDEX, 888L).isPresent());
            assertEquals(1L, metrics.localSnapshot().get("stored_documents"));
        }
    }

    private Worker startPassiveWorker(String workerId) throws Exception {
        Map<String, String> env = new HashMap<>();
        env.put("WORKER_ROLES", "search");
        env.put("NODE_ID", "node-" + workerId);
        env.put("WORKER_ID", workerId);
        env.put("SERVER_PORT", "0");
        env.put("SERVER_BIND", "127.0.0.1");
        env.put("ADVERTISE_HOST", "127.0.0.1");
        env.put("HZ_CLUSTER_NAME", "crawl-handler-test-" + workerId + "-" + System.nanoTime());
        env.put("HZ_PORT", "6201");
        env.put("HZ_MEMBERS", "127.0.0.1");
        env.put("HZ_JOIN_WAIT_S", "1");
        env.put("DATA_DIR", tempDir.resolve(workerId).toString());
        env.put("CORPUS_DIR", tempDir.toString());
        WorkerConfig cfg = WorkerConfig.from(AppConfig.load(WorkerConfig.DEFAULTS, env, new Properties()));
        Worker worker = new Worker(cfg).start();
        activeWorkers.add(worker);
        return worker;
    }

    private void assertInvalidConfig(Worker hostWorker, Map<String, String> overrides) {
        Map<String, String> entries = new HashMap<>();
        entries.put("worker.roles", "crawl");
        entries.put("node.id", "node-cfg");
        entries.put("worker.id", "w-cfg");
        entries.put("design", "A");
        entries.put("server.bind", "127.0.0.1");
        entries.put("server.port", "0");
        entries.put("advertise.host", "127.0.0.1");
        entries.put("hz.cluster.name", "cfg-check");
        entries.put("hz.port", "6250");
        entries.put("hz.port.count", "5");
        entries.put("hz.members", "127.0.0.1");
        entries.put("hz.join.wait.s", "1");
        entries.put("data.dir", tempDir.resolve("cfg").toString());
        entries.putAll(overrides);
        WorkerConfig invalidCfg = WorkerConfig.from(AppConfig.of(entries));
        WorkerContext ctx = new WorkerContext(invalidCfg, hostWorker.hazelcast(), hostWorker.coordination(), null);
        CrawlRole crawlRole = new CrawlRole();
        assertThrows(ConfigException.class, () -> crawlRole.start(ctx));
    }
}
