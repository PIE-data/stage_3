package es.ulpgc.piedata.bench;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;

/**
 * Query response time under concurrent load (brief section 4.2): {@code concurrency} clients,
 * each sending {@code GET /search} requests one after the other (closed loop, no think time) for
 * {@code duration} seconds after {@code warmup} seconds that are not measured.
 *
 * <p>Every request carries {@code X-Request-ID: <run id>-c<client>-<n>}. With {@code --expected}
 * (written by {@code capture}) every answer is also checked: a 200 whose body differs from the
 * expected one is counted in {@code wrong_results}, so a design that answers fast but wrong is
 * visible in the same run.
 *
 * <p>Output: {@code summary.json} (throughput, latency mean/sd/percentiles/max, errors, timeouts,
 * wrong results, answers per backend), {@code requests.csv} (every measured request) and
 * {@code timeline.csv} (per second).
 */
final class SearchLoad {

    /**
     * One measured request. {@code total} = matching books reported by Search, -1 if unknown;
     * {@code correct}: 1 matches the expected body, 0 differs, -1 not checked.
     */
    record Sample(long startMs, double latencyMs, int status, int total, int correct, String servedBy) {
    }

    /** What one measurement needs; shared by {@code search} and {@code ramp}. */
    record Plan(List<String> lines, List<URI> uris, Map<String, String> expected, int concurrency,
                int warmupS, int durationS, String runId) {
    }

    private static final java.util.regex.Pattern TOTAL = java.util.regex.Pattern.compile("\"total\"\\s*:\\s*(\\d+)");

    private SearchLoad() {
    }

    static Map<String, Object> run(Args args) throws Exception {
        String base = trimSlash(args.get("url"));
        List<String> queries = readQueries(args.getPath("queries"));
        int concurrency = args.getInt("concurrency", 1);
        int warmupS = args.getInt("warmup", 10);
        int durationS = args.getInt("duration", 60);
        int limit = args.getInt("limit", 10);
        int timeoutS = args.getInt("timeout", 30);
        String expectedFile = args.get("expected", null);
        Output out = new Output(args.getPath("out"));
        Map<String, Object> summary = Output.head("search", args);
        args.rejectUnknown();
        if (concurrency < 1 || durationS < 1 || warmupS < 0 || timeoutS < 1) {
            throw new IllegalArgumentException("concurrency, duration and timeout must be >= 1, warmup >= 0");
        }
        Map<String, String> expected = expectedFile == null ? Map.of() : Equivalence.readExpected(Path.of(expectedFile));

        Http http = new Http(Duration.ofSeconds(timeoutS));
        Plan plan = new Plan(queries, uris(base, queries, limit), expected, concurrency, warmupS, durationS,
                (String) summary.get("run_id"));
        List<Sample> list = measure(http, plan);

        summary.put("queries", queries.size());
        summary.put("verified", !expected.isEmpty());
        summary.putAll(metrics(list, concurrency, durationS));

        List<String> rows = new ArrayList<>();
        for (Sample s : list) {
            rows.add(s.startMs() + "," + String.format(java.util.Locale.ROOT, "%.3f", s.latencyMs()) + ","
                    + s.status() + "," + s.total() + "," + s.correct() + "," + (s.servedBy() == null ? "" : s.servedBy()));
        }
        out.csv("requests.csv", "start_ms,latency_ms,status,total,correct,served_by", rows);
        out.csv("timeline.csv", "second,requests,errors,p95_ms", timeline(list, durationS));
        out.finish(summary);
        return summary;
    }

    static List<URI> uris(String base, List<String> queries, int limit) {
        List<URI> uris = new ArrayList<>();
        for (String q : queries) {
            uris.add(URI.create(trimSlash(base) + "/search?" + queryString(q, limit)));
        }
        return uris;
    }

    /** Runs the closed-loop clients and returns the requests that started and ended in the window. */
    static List<Sample> measure(Http http, Plan p) throws InterruptedException {
        ConcurrentLinkedQueue<Sample> samples = new ConcurrentLinkedQueue<>();
        long t0 = System.nanoTime();
        long measureFrom = t0 + p.warmupS() * 1_000_000_000L;
        long end = measureFrom + p.durationS() * 1_000_000_000L;
        CountDownLatch done = new CountDownLatch(p.concurrency());
        for (int c = 0; c < p.concurrency(); c++) {
            int client = c;   // client c starts at query c: clients do not send the same query in lockstep
            Thread t = new Thread(() -> {
                try {
                    int i = client;
                    long n = 0;
                    while (System.nanoTime() < end) {
                        int q = i++ % p.uris().size();
                        String requestId = p.runId() + "-c" + client + "-" + (n++);
                        long s = System.nanoTime();
                        Http.Reply reply = http.get(p.uris().get(q), requestId);
                        long e = System.nanoTime();
                        if (s >= measureFrom && e <= end) {
                            samples.add(new Sample((s - measureFrom) / 1_000_000, (e - s) / 1e6, reply.status(),
                                    reply.ok() ? total(reply.body()) : -1,
                                    correct(p.expected(), p.lines().get(q), reply), reply.servedBy()));
                        }
                    }
                } finally {
                    done.countDown();
                }
            }, "search-client-" + c);
            t.start();
        }
        done.await();
        List<Sample> list = new ArrayList<>(samples);
        list.sort((a, b) -> Long.compare(a.startMs(), b.startMs()));
        return list;
    }

    private static int correct(Map<String, String> expected, String line, Http.Reply reply) {
        String sha = expected.get(line);
        if (sha == null || !reply.ok()) {
            return -1;
        }
        return sha.equals(Http.sha256(reply.body())) ? 1 : 0;
    }

    /** The measured figures of one window (also one step of a ramp). */
    static Map<String, Object> metrics(List<Sample> list, int concurrency, int durationS) {
        Map<String, Object> m = new LinkedHashMap<>();
        double[] ok = list.stream().filter(s -> s.status() == 200).mapToDouble(Sample::latencyMs).toArray();
        long timeouts = list.stream().filter(s -> s.status() == Http.TIMEOUT).count();
        m.put("concurrency", concurrency);
        m.put("measured_s", durationS);
        m.put("requests", list.size());
        m.put("errors", list.size() - ok.length);
        m.put("timeouts", timeouts);
        m.put("error_rate", list.isEmpty() ? 0.0 : Stats.r((list.size() - ok.length) / (double) list.size()));
        m.put("throughput_qps", Stats.r(ok.length / (double) durationS));
        m.put("latency_ms", Stats.of(ok).toMap());
        m.put("checked_results", list.stream().filter(s -> s.correct() >= 0).count());
        m.put("wrong_results", list.stream().filter(s -> s.correct() == 0).count());
        // a search on an empty index also answers 200 with total 0: these show it
        List<Sample> answered = list.stream().filter(x -> x.status() == 200).toList();
        m.put("empty_results", answered.stream().filter(x -> x.total() == 0).count());
        m.put("results_total", Stats.of(answered.stream().filter(x -> x.total() >= 0)
                .mapToDouble(Sample::total).toArray()).toMap());
        Map<String, Long> servedBy = new TreeMap<>();
        for (Sample s : answered) {
            servedBy.merge(s.servedBy() == null ? "unknown" : s.servedBy(), 1L, Long::sum);
        }
        m.put("served_by", servedBy);
        return m;
    }

    /** The {@code total} of a Search response, read without parsing the whole JSON; -1 if absent. */
    static int total(String body) {
        java.util.regex.Matcher m = TOTAL.matcher(body);
        return m.find() ? Integer.parseInt(m.group(1)) : -1;
    }

    static List<String> timeline(List<Sample> samples, int durationS) {
        List<List<Sample>> perSecond = new ArrayList<>();
        for (int i = 0; i < durationS; i++) {
            perSecond.add(new ArrayList<>());
        }
        for (Sample s : samples) {
            int sec = (int) Math.min(durationS - 1, s.startMs() / 1000);
            perSecond.get(sec).add(s);
        }
        List<String> rows = new ArrayList<>();
        for (int i = 0; i < durationS; i++) {
            List<Sample> l = perSecond.get(i);
            double[] ok = l.stream().filter(s -> s.status() == 200).mapToDouble(Sample::latencyMs).toArray();
            Object p95 = ok.length == 0 ? "" : Stats.r(Stats.of(ok).p95());
            rows.add(i + "," + l.size() + "," + (l.size() - ok.length) + "," + p95);
        }
        return rows;
    }

    /**
     * One query per line; blank lines and lines starting with {@code #} are skipped. A line with
     * {@code =} is a ready query string ({@code q=love&author=austen}), otherwise it is the text of q.
     */
    static List<String> readQueries(Path file) throws IOException {
        List<String> q = Files.readAllLines(file, StandardCharsets.UTF_8).stream()
                .map(String::strip).filter(s -> !s.isEmpty() && !s.startsWith("#")).toList();
        if (q.isEmpty()) {
            throw new IllegalArgumentException("no queries in " + file);
        }
        return q;
    }

    static String queryString(String line, int limit) {
        String qs = line.contains("=") ? line : "q=" + URLEncoder.encode(line, StandardCharsets.UTF_8);
        return qs.contains("limit=") ? qs : qs + "&limit=" + limit;
    }

    static String trimSlash(String url) {
        return url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
    }
}
