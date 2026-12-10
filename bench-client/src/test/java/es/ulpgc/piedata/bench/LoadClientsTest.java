package es.ulpgc.piedata.bench;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpServer;
import es.ulpgc.piedata.common.datalake.HashLayout;
import es.ulpgc.piedata.common.datalake.Receipt;
import es.ulpgc.piedata.common.datalake.ReceiptStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The load clients against a fake HTTP service. */
class LoadClientsTest {

    @TempDir
    Path dir;

    private HttpServer http;

    @BeforeEach
    void setUp() throws Exception {
        http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        http.start();
    }

    @AfterEach
    void tearDown() throws Exception {
        http.stop(0);
    }

    private String httpBase() {
        return "http://127.0.0.1:" + http.getAddress().getPort();
    }

    private static void reply(com.sun.net.httpserver.HttpExchange ex, int status, String body) throws java.io.IOException {
        byte[] b = body.getBytes(StandardCharsets.UTF_8);
        ex.sendResponseHeaders(status, b.length);
        ex.getResponseBody().write(b);
        ex.close();
    }

    private static JsonObject summary(Path out) throws Exception {
        return JsonParser.parseString(Files.readString(out.resolve("summary.json"))).getAsJsonObject();
    }

    @Test
    void searchLoadMeasuresLatencyAndCountsErrors() throws Exception {
        java.util.Set<String> requestIds = java.util.concurrent.ConcurrentHashMap.newKeySet();
        http.createContext("/search", ex -> {
            requestIds.add(String.valueOf(ex.getRequestHeaders().getFirst("X-Request-ID")));
            ex.getResponseHeaders().add("X-Served-By", "node-1/w1");
            String q = ex.getRequestURI().getQuery();
            if (q.contains("q=bad")) {
                reply(ex, 500, "{}");
            } else {
                reply(ex, 200, "{\"query\":\"x\",\"total\": " + (q.contains("q=love") ? 0 : 3) + ",\"results\":[]}");
            }
        });
        Path queries = dir.resolve("queries.txt");
        Files.writeString(queries, "# test\nlove\nbad\nwhite whale\n");
        Path out = dir.resolve("search");
        SearchLoad.run(new Args(new String[]{"--url", httpBase(), "--queries", queries.toString(),
                "--concurrency", "3", "--warmup", "0", "--duration", "2", "--out", out.toString(), "--label", "t"}, 0));

        JsonObject s = summary(out);
        long requests = s.get("requests").getAsLong();
        long errors = s.get("errors").getAsLong();
        assertTrue(requests > 10, s.toString());
        assertTrue(errors > 0 && errors < requests, "one query in three fails: " + s);
        assertEquals("t", s.get("label").getAsString());
        assertTrue(s.getAsJsonObject("latency_ms").get("p95").getAsDouble() > 0);
        long empty = s.get("empty_results").getAsLong();
        assertTrue(empty > 0 && empty < requests - errors, "one query in three has 0 results: " + s);
        assertEquals(3.0, s.getAsJsonObject("results_total").get("max").getAsDouble());
        assertEquals(requests + 1, Files.readAllLines(out.resolve("requests.csv")).size());
        assertEquals(2 + 1, Files.readAllLines(out.resolve("timeline.csv")).size());

        String runId = s.get("run_id").getAsString();
        assertTrue(runId.startsWith("t-"), runId);
        assertTrue(requestIds.contains(runId + "-c0-0"), "request ids carry the run id: " + requestIds.size());
        assertTrue(s.getAsJsonObject("served_by").get("node-1/w1").getAsLong() > 0, s.toString());
        assertEquals(0, s.get("checked_results").getAsLong(), "no --expected: nothing checked");
        List<String> runs = Files.readAllLines(dir.resolve("runs.csv"));
        assertEquals("run_id,kind,label,started_at,dir", runs.get(0));
        assertTrue(runs.get(1).startsWith(runId + ",search,t,"), runs.toString());
    }

    @Test
    void wrongAnswersAreCountedAndListed() throws Exception {
        AtomicBoolean broken = new AtomicBoolean(false);
        http.createContext("/search", ex -> {
            String q = ex.getRequestURI().getQuery();
            int total = q.contains("q=whale") && broken.get() ? 1 : 2;
            reply(ex, 200, "{\"query\":\"x\",\"total\":" + total + ",\"results\":[]}");
        });
        Path queries = dir.resolve("queries.txt");
        Files.writeString(queries, "love\nwhale\nq=sea&author=melville\n");
        Path expected = dir.resolve("expected.tsv");
        Equivalence.capture(new Args(new String[]{"--url", httpBase(), "--queries", queries.toString(),
                "--out", expected.toString()}, 0));
        assertEquals(3, Equivalence.readExpected(expected).size());

        Path same = dir.resolve("runs").resolve("same");
        Equivalence.verify(new Args(new String[]{"--url", httpBase(), "--expected", expected.toString(),
                "--out", same.toString()}, 0));
        assertEquals(0, summary(same).get("different").getAsInt());

        broken.set(true);
        Path diff = dir.resolve("runs").resolve("diff");
        Equivalence.verify(new Args(new String[]{"--url", httpBase(), "--expected", expected.toString(),
                "--out", diff.toString()}, 0));
        assertEquals(1, summary(diff).get("different").getAsInt());
        assertTrue(Files.readString(diff.resolve("differences.csv")).contains("\"whale\",200,1,"));

        Path load = dir.resolve("runs").resolve("load");
        SearchLoad.run(new Args(new String[]{"--url", httpBase(), "--queries", queries.toString(),
                "--expected", expected.toString(), "--warmup", "0", "--duration", "1", "--out", load.toString()}, 0));
        JsonObject s = summary(load);
        assertTrue(s.get("verified").getAsBoolean());
        long wrong = s.get("wrong_results").getAsLong();
        assertTrue(wrong > 0 && wrong < s.get("checked_results").getAsLong(), s.toString());
        assertEquals(3, Files.readAllLines(dir.resolve("runs").resolve("runs.csv")).size() - 1);
    }

    @Test
    void rampRunsEveryStepWithinTheLimits() throws Exception {
        http.createContext("/search", ex -> reply(ex, 200, "{\"total\":1,\"results\":[]}"));
        Path queries = dir.resolve("queries.txt");
        Files.writeString(queries, "love\n");
        Path out = dir.resolve("ramp");
        Ramp.run(new Args(new String[]{"--url", httpBase(), "--queries", queries.toString(), "--steps", "1,2",
                "--warmup", "0", "--step-duration", "1", "--out", out.toString(), "--label", "r"}, 0));
        JsonObject s = summary(out);
        assertEquals(2, s.get("steps_run").getAsInt(), s.toString());
        assertEquals("all steps done", s.get("stop_reason").getAsString());
        assertTrue(s.get("peak_qps").getAsDouble() > 0);
        assertEquals(3, Files.readAllLines(out.resolve("ramp.csv")).size());
    }

    @Test
    void rampFindsPeakAndKnee() {
        List<Map<String, Object>> steps = List.of(
                Ramp.step(1, 100, 10, 0), Ramp.step(2, 190, 11, 0), Ramp.step(4, 195, 20, 0),
                Ramp.step(8, 230, 2000, 0), Ramp.step(16, 150, 50, 0.2));
        assertEquals(2, Ramp.knee(steps, 0.05), "4 clients add less than 5 %");
        assertEquals(4, Ramp.peak(steps, 0.01, 1000).get("concurrency"), "8 is over the p95 limit");
        assertTrue(Ramp.overLimit(steps.get(4), 0.01, 1000).startsWith("error rate"));
        assertEquals(null, Ramp.overLimit(steps.get(0), 0.01, 1000));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () -> Ramp.parseSteps("4,2"));
    }

    /** Fake cluster: a job makes book 77 searchable on backend 1 after 200 ms, on backend 2 after 400 ms. */
    @Test
    void freshnessWaitsForEveryBackend() throws Exception {
        java.util.concurrent.atomic.AtomicLong submitted = new java.util.concurrent.atomic.AtomicLong();
        http.createContext("/admin/jobs", ex -> {
            String q = ex.getRequestURI().getQuery();
            boolean first = submitted.compareAndSet(0, System.nanoTime());
            assertTrue(q.equals("ids=77"), q);
            reply(ex, 201, "{\"job_id\":\"j\",\"created\":" + (first ? 1 : 0) + "}");
        });
        for (int b = 1; b <= 2; b++) {
            long delayMs = 200L * b;
            http.createContext("/b" + b + "/search", ex -> {
                long t = submitted.get();
                boolean visible = t != 0 && (System.nanoTime() - t) / 1_000_000 >= delayMs;
                reply(ex, 200, "{\"total\":" + (visible ? 1 : 0) + ",\"results\":["
                        + (visible ? "{\"book_id\":77,\"title\":\"x\"}" : "") + "]}");
            });
        }
        Path probes = dir.resolve("probes.tsv");
        Files.writeString(probes, "# test\n77\tzyzzyva\n77\tzyzzyva\n");
        Path out = dir.resolve("fresh");
        Freshness.run(new Args(new String[]{"--admin", httpBase(), "--backends", httpBase() + "/b1," + httpBase() + "/b2",
                "--probes", probes.toString(), "--poll-ms", "20", "--out", out.toString()}, 0));
        JsonObject s = summary(out);
        assertEquals(1, s.get("measured").getAsInt(), s.toString());
        assertEquals(1, s.get("skipped").getAsInt(), "the second probe is already visible");
        double last = s.getAsJsonObject("freshness_ms").get("max").getAsDouble();
        double first = s.getAsJsonObject("first_backend_ms").get("max").getAsDouble();
        assertTrue(last >= 400 && first >= 200 && first < last, s.toString());
        assertEquals(2, s.getAsJsonObject("per_backend_ms").size());
    }

    @Test
    void freshnessHelpers() {
        assertTrue(Freshness.contains(new Http.Reply(200, "{\"results\":[{\"book_id\": 77}]}", null, null), 77));
        assertTrue(!Freshness.contains(new Http.Reply(200, "{\"results\":[{\"book_id\":771}]}", null, null), 77));
        assertTrue(!Freshness.contains(new Http.Reply(500, "{\"book_id\":77}", null, null), 77));
        String consul = "[{\"Node\":{\"Address\":\"10.0.0.12\"},\"Service\":{\"Address\":\"\",\"Port\":7102}},"
                + "{\"Node\":{\"Address\":\"10.0.0.11\"},\"Service\":{\"Address\":\"10.0.0.11\",\"Port\":7101}}]";
        assertEquals(List.of("http://10.0.0.11:7101", "http://10.0.0.12:7102"), Freshness.parseConsul(consul));
    }

    @Test
    void probesPickATermOfThatBookOnly() throws Exception {
        Path db = dir.resolve("datamart.db");
        try (java.sql.Connection c = java.sql.DriverManager.getConnection("jdbc:sqlite:" + db);
             java.sql.Statement st = c.createStatement()) {
            st.executeUpdate("CREATE TABLE terms (term TEXT PRIMARY KEY, df INTEGER NOT NULL)");
            st.executeUpdate("CREATE TABLE postings (term TEXT, book_id INTEGER, tf INTEGER, positions TEXT)");
            st.executeUpdate("INSERT INTO terms VALUES ('whale', 2), ('ahab', 1), ('pequod', 1), ('darcy', 1)");
            st.executeUpdate("INSERT INTO postings VALUES ('whale', 1, 50, ''), ('whale', 2, 1, ''),"
                    + " ('ahab', 1, 9, ''), ('pequod', 1, 3, ''), ('darcy', 2, 4, '')");
        }
        Path books = dir.resolve("books.txt");
        Files.writeString(books, "1\n2\n3\n");
        Path out = dir.resolve("probes.tsv");
        Map<String, Object> r = Probes.run(new Args(new String[]{"--datamart", db.toString(), "--books", books.toString(),
                "--out", out.toString()}, 0));
        assertEquals(2, r.get("probes"));
        assertEquals(1, r.get("books_without_unique_term"));
        List<Freshness.Probe> p = Freshness.readProbes(out);
        assertEquals(List.of(new Freshness.Probe(1, "ahab"), new Freshness.Probe(2, "darcy")), p);
    }

    /** Fake ingestion: 202 and, a moment later, the BookIndexed of that book; book 3 is "already ingested". */
    @Test
    void aggregateGroupsRepeatedRunsByLabel() throws Exception {
        for (int i = 1; i <= 3; i++) {
            Path run = dir.resolve("runs").resolve("r" + i);
            Files.createDirectories(run);
            Files.writeString(run.resolve("summary.json"),
                    "{\"kind\":\"search\",\"label\":\"c4\",\"throughput_qps\":" + (i * 10) + ",\"latency_ms\":{\"p95\":2}}");
        }
        Path csv = dir.resolve("agg.csv");
        Aggregate.run(new Args(new String[]{"--runs", dir.resolve("runs").toString(), "--out", csv.toString()}, 0));
        List<String> rows = Files.readAllLines(csv);
        assertEquals("label,kind,runs,metric,mean,sd,min,max", rows.get(0));
        assertTrue(rows.contains("c4,search,3,throughput_qps,20.000,10.000,10.000,30.000"), rows.toString());
        assertTrue(rows.contains("c4,search,3,latency_ms.p95,2.000,0.000,2.000,2.000"), rows.toString());
    }

    @Test
    void rejectsUnknownOptions() {
        Args a = new Args(new String[]{"--url", "x", "--concurency", "4"}, 0);
        a.get("url");
        IllegalArgumentException e = org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, a::rejectUnknown);
        assertTrue(e.getMessage().contains("concurency"));
    }

    /** Fake cluster: 10 crawl tasks done 0.2 s after the job, 10 index tasks 0.4 s after, lag 0 at 0.6 s. */
    @Test
    void ingestMeasuresStoredAndIndexedDocumentsPerSecond() throws Exception {
        java.util.concurrent.atomic.AtomicLong submitted = new java.util.concurrent.atomic.AtomicLong();
        http.createContext("/admin/jobs", ex -> {
            submitted.set(System.nanoTime());
            assertEquals("manifest=1000&count=10", ex.getRequestURI().getQuery());
            reply(ex, 201, "{\"job_id\":\"j\",\"requested\":10,\"created\":10}");
        });
        http.createContext("/admin/tasks/summary", ex -> {
            long t = submitted.get();
            long ms = t == 0 ? -1 : (System.nanoTime() - t) / 1_000_000;
            String crawl = ms < 0 ? "{}" : ms < 200 ? "{\"PENDING\":10}" : "{\"DONE\":9,\"FAILED\":1}";
            String index = ms < 200 ? "{}" : ms < 400 ? "{\"CLAIMED\":9}" : "{\"DONE\":9}";
            int docs = ms < 200 ? 0 : 9;
            reply(ex, 200, "{\"tasks\":{\"crawl\":" + crawl + ",\"index\":" + index + "},\"documents\":" + docs + "}");
        });
        http.createContext("/b1/status", ex -> {
            long ms = (System.nanoTime() - submitted.get()) / 1_000_000;
            reply(ex, 200, "{\"role_status\":{\"search\":{\"index\":{\"lag\":" + (ms < 600 ? 2 : 0) + ",\"max_lag\":1}}}}");
        });
        Path out = dir.resolve("ingest");
        Ingest.run(new Args(new String[]{"--admin", httpBase(), "--count", "10", "--poll-ms", "100",
                "--backends", httpBase() + "/b1", "--out", out.toString()}, 0));
        JsonObject s = summary(out);
        assertTrue(s.get("completed").getAsBoolean(), s.toString());
        assertEquals(9, s.get("stored_documents").getAsLong());
        assertEquals(1, s.get("crawl_failed").getAsLong());
        assertEquals(9, s.get("indexed_documents").getAsLong());
        double crawlMs = s.get("crawl_complete_ms").getAsDouble();
        double indexMs = s.get("index_complete_ms").getAsDouble();
        double lagMs = s.get("all_backends_lag0_ms").getAsDouble();
        assertTrue(crawlMs >= 200 && indexMs >= 400 && lagMs >= 600 && crawlMs <= indexMs, s.toString());
        assertTrue(s.get("indexing_docs_per_s").getAsDouble() > 0);
        assertTrue(Files.readAllLines(out.resolve("timeline.csv")).size() > 3);
        assertEquals(2, Ingest.maxLag("{\"lag\":2,\"max_lag\":5}"));
    }
}
