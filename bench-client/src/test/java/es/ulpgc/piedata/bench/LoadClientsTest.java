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
        http.createContext("/search", ex -> {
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
}
