package es.ulpgc.piedata.bench;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Ingestion and indexing throughput (brief §4.2), measured from the client with one clock: the
 * client submits a job ({@code POST /admin/jobs?manifest=M&count=N}) and reads
 * {@code GET /admin/tasks/summary} every {@code --poll-ms} until every crawl and index task of
 * the job is DONE or FAILED.
 *
 * <ul>
 *   <li>ingestion = stored documents per second, completion point = no crawl task open and the
 *       crawl tasks of the job all terminal;</li>
 *   <li>indexing = index tasks DONE per second (documents/s, the same unit in A and B),
 *       completion point = no crawl or index task open;</li>
 *   <li>with {@code --backends}: also the time until every search backend reports lag 0
 *       (design A applies deltas after the index task; design B reports no lag).</li>
 * </ul>
 *
 * The cluster should be empty (or idle) at the start: counts are taken as differences from the
 * summary read just before the submission. Output: {@code timeline.csv} (one row per poll) and
 * {@code summary.json}.
 */
final class Ingest {

    private static final Pattern LAG = Pattern.compile("\"lag\"\\s*:\\s*(\\d+)");

    /** Counts read from one summary. */
    record Counts(long crawlDone, long crawlFailed, long crawlOpen, long indexDone, long indexFailed,
                  long indexOpen, long documents) {
    }

    private Ingest() {
    }

    static Map<String, Object> run(Args args) throws Exception {
        String admin = SearchLoad.trimSlash(args.get("admin"));
        String manifest = args.get("manifest", "1000");
        String count = args.get("count", null);
        String backendList = args.get("backends", null);
        int pollMs = args.getInt("poll-ms", 1000);
        int timeoutS = args.getInt("timeout", 3600);
        Output out = new Output(args.getPath("out"));
        Map<String, Object> summary = Output.head("ingest", args);
        args.rejectUnknown();
        if (pollMs < 100 || timeoutS < 1) {
            throw new IllegalArgumentException("poll-ms must be >= 100 and timeout >= 1");
        }
        String runId = (String) summary.get("run_id");
        Http http = new Http(Duration.ofSeconds(10));

        Counts before = counts(http, admin, runId + "-before");
        if (before.crawlOpen() + before.indexOpen() > 0) {
            throw new IllegalStateException("the cluster still has open crawl/index tasks: wait for them first");
        }
        String query = "manifest=" + manifest + (count == null ? "" : "&count=" + count);
        long t0 = System.nanoTime();
        // Creating ~1000 tasks with synchronous backups can take well over the 10 s used for polls.
        Http slow = new Http(Duration.ofSeconds(300));
        Http.Reply job = slow.post(URI.create(admin + "/admin/jobs?" + query), runId + "-job");
        if (job.status() != 201) {
            throw new IllegalStateException("job answered " + job.status() + " " + job.body()
                    + (job.status() == Http.TIMEOUT ? " (timeout: the job may still be created, restart from an empty cluster)" : ""));
        }
        JsonObject j = JsonParser.parseString(job.body()).getAsJsonObject();
        long created = j.get("created").getAsLong();

        List<String> rows = new ArrayList<>();
        double crawlCompleteMs = -1;
        double indexCompleteMs = -1;
        double firstIndexMs = -1;
        Counts last = before;
        long timeoutMs = timeoutS * 1000L;
        while (true) {
            Counts c = counts(http, admin, runId + "-poll");
            double ms = (System.nanoTime() - t0) / 1e6;   // when the state was observed
            last = c;
            long crawlTerminal = (c.crawlDone() - before.crawlDone()) + (c.crawlFailed() - before.crawlFailed());
            long indexDone = c.indexDone() - before.indexDone();
            rows.add(String.format(java.util.Locale.ROOT, "%.0f,%d,%d,%d,%d,%d,%d,%d", ms,
                    c.crawlDone() - before.crawlDone(), c.crawlFailed() - before.crawlFailed(), c.crawlOpen(),
                    indexDone, c.indexFailed() - before.indexFailed(), c.indexOpen(), c.documents() - before.documents()));
            if (firstIndexMs < 0 && indexDone > 0) {
                firstIndexMs = ms;
            }
            if (crawlCompleteMs < 0 && crawlTerminal >= created && c.crawlOpen() == 0) {
                crawlCompleteMs = ms;
            }
            if (crawlCompleteMs >= 0 && c.crawlOpen() == 0 && c.indexOpen() == 0) {
                indexCompleteMs = ms;
                break;
            }
            if (ms > timeoutMs) {
                break;
            }
            Thread.sleep(pollMs);
        }

        double visibleMs = -1;
        if (indexCompleteMs >= 0 && backendList != null) {
            visibleMs = waitLagZero(http, Freshness.split(backendList), t0, pollMs, timeoutMs);
        }

        long stored = last.documents() - before.documents();
        long indexed = last.indexDone() - before.indexDone();
        summary.put("manifest", manifest);
        summary.put("requested", j.get("requested").getAsLong());
        summary.put("created", created);
        summary.put("poll_ms", pollMs);
        summary.put("completed", indexCompleteMs >= 0);
        summary.put("stored_documents", stored);
        summary.put("crawl_failed", last.crawlFailed() - before.crawlFailed());
        summary.put("crawl_complete_ms", Stats.r(crawlCompleteMs));
        summary.put("ingestion_docs_per_s", crawlCompleteMs > 0 ? Stats.r(stored / (crawlCompleteMs / 1000)) : null);
        summary.put("indexed_documents", indexed);
        summary.put("index_failed", last.indexFailed() - before.indexFailed());
        summary.put("index_complete_ms", Stats.r(indexCompleteMs));
        summary.put("first_index_done_ms", Stats.r(firstIndexMs));
        summary.put("indexing_docs_per_s", indexCompleteMs > 0 ? Stats.r(indexed / (indexCompleteMs / 1000)) : null);
        summary.put("indexing_docs_per_s_active", indexCompleteMs > firstIndexMs && firstIndexMs >= 0
                ? Stats.r(indexed / ((indexCompleteMs - firstIndexMs) / 1000)) : null);
        summary.put("all_backends_lag0_ms", backendList == null ? null : Stats.r(visibleMs));
        out.csv("timeline.csv", "ms,crawl_done,crawl_failed,crawl_open,index_done,index_failed,index_open,documents", rows);
        out.finish(summary);
        if (indexCompleteMs < 0) {
            throw new IllegalStateException("job not finished within " + timeoutS + " s (summary written)");
        }
        return summary;
    }

    static Counts counts(Http http, String admin, String requestId) {
        Http.Reply r = http.get(URI.create(admin + "/admin/tasks/summary"), requestId);
        if (!r.ok()) {
            throw new IllegalStateException("tasks summary answered " + r.status());
        }
        return parse(r.body());
    }

    static Counts parse(String body) {
        JsonObject o = JsonParser.parseString(body).getAsJsonObject();
        JsonObject tasks = o.getAsJsonObject("tasks");
        long[] crawl = states(tasks, "crawl");
        long[] index = states(tasks, "index");
        JsonElement docs = o.get("documents");
        return new Counts(crawl[0], crawl[1], crawl[2], index[0], index[1], index[2], docs == null ? 0 : docs.getAsLong());
    }

    /** {DONE, FAILED, PENDING + CLAIMED} of one task type. */
    private static long[] states(JsonObject tasks, String type) {
        long[] out = new long[3];
        if (tasks == null || !tasks.has(type)) {
            return out;
        }
        for (Map.Entry<String, JsonElement> e : tasks.getAsJsonObject(type).entrySet()) {
            long n = e.getValue().getAsLong();
            switch (e.getKey()) {
                case "DONE" -> out[0] += n;
                case "FAILED" -> out[1] += n;
                default -> out[2] += n;
            }
        }
        return out;
    }

    private static double waitLagZero(Http http, List<String> backends, long t0, int pollMs, long timeoutMs)
            throws InterruptedException {
        while ((System.nanoTime() - t0) / 1_000_000 < timeoutMs) {
            boolean all = true;
            for (String b : backends) {
                Http.Reply r = http.get(URI.create(b + "/status"), null);
                if (!r.ok() || maxLag(r.body()) > 0) {
                    all = false;
                    break;
                }
            }
            if (all) {
                return (System.nanoTime() - t0) / 1e6;
            }
            Thread.sleep(Math.min(pollMs, 200));
        }
        return -1;
    }

    static long maxLag(String status) {
        long max = 0;
        Matcher m = LAG.matcher(status);
        while (m.find()) {
            max = Math.max(max, Long.parseLong(m.group(1)));
        }
        return max;
    }
}
