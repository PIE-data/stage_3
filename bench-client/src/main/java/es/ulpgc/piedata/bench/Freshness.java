package es.ulpgc.piedata.bench;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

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
import java.util.regex.Pattern;

/**
 * Index freshness measured from the client with one clock (issue #8): for each probe book, the
 * client submits a job with that one book ({@code POST /admin/jobs?ids=N}), then polls
 * {@code GET /search?q=<probe term>} on every ready search backend until the book is in the
 * answer. Freshness of the book = time until the LAST backend shows it (one backend that is
 * still behind is a stale answer for some users); the first backend is reported too.
 *
 * <p>The probe term occurs only in that book (df = 1 in the reference datamart, see
 * {@code probes}), so the answer is small and the check does not depend on ranking. Books are
 * measured one after the other; run {@code search} at the same time to measure freshness under load.
 *
 * <p>Backends: {@code --backends URL,URL,...} or {@code --consul URL} (passing instances of
 * service {@code --service}, default {@code pie-worker}, with tag {@code --tag}, default
 * {@code search}, as registered by the workers (#6); read again before every book).
 */
final class Freshness {

    /** One probe: a book that is not yet in the index and a term found only in it. */
    record Probe(long bookId, String term) {
    }

    private Freshness() {
    }

    static Map<String, Object> run(Args args) throws Exception {
        String admin = SearchLoad.trimSlash(args.get("admin"));
        String backendList = args.get("backends", null);
        String consul = args.get("consul", null);
        String service = args.get("service", "pie-worker");
        String serviceTag = args.get("tag", "search");
        List<Probe> probes = readProbes(args.getPath("probes"));
        int n = args.getInt("n", probes.size());
        int pollMs = args.getInt("poll-ms", 50);
        int timeoutS = args.getInt("timeout", 300);
        Output out = new Output(args.getPath("out"));
        Map<String, Object> summary = Output.head("freshness", args);
        args.rejectUnknown();
        if ((backendList == null) == (consul == null)) {
            throw new IllegalArgumentException("give exactly one of --backends and --consul");
        }
        if (n < 1 || pollMs < 1 || timeoutS < 1) {
            throw new IllegalArgumentException("n, poll-ms and timeout must be >= 1");
        }
        String runId = (String) summary.get("run_id");
        Http http = new Http(Duration.ofSeconds(10));

        List<String> rows = new ArrayList<>();
        List<Double> lastMs = new ArrayList<>();
        List<Double> firstMs = new ArrayList<>();
        Map<String, List<Double>> perBackend = new TreeMap<>();
        int measured = 0;
        int skipped = 0;
        int timedOut = 0;
        int backendsMax = 0;
        for (Probe p : probes.subList(0, Math.min(n, probes.size()))) {
            List<String> backends = backendList != null ? split(backendList) : fromConsul(http, consul, service, serviceTag);
            if (backends.isEmpty()) {
                throw new IllegalStateException("no ready search backend");
            }
            backendsMax = Math.max(backendsMax, backends.size());
            String tag = runId + "-b" + p.bookId();
            if (visibleAnywhere(http, backends, p, tag)) {
                rows.add(p.bookId() + "," + p.term() + ",,skipped: already visible");
                skipped++;
                continue;
            }
            long t0 = System.nanoTime();
            Http.Reply job = http.post(URI.create(admin + "/admin/jobs?ids=" + p.bookId()), tag + "-job");
            if (job.status() != 201) {
                throw new IllegalStateException("job for book " + p.bookId() + " answered " + job.status() + " " + job.body());
            }
            if (created(job.body()) == 0) {
                rows.add(p.bookId() + "," + p.term() + ",,skipped: book already has a crawl task");
                skipped++;
                continue;
            }
            Map<String, Double> seen = poll(http, backends, p, tag, t0, pollMs, timeoutS * 1000L);
            double last = -1;
            double first = Double.MAX_VALUE;
            for (String b : backends) {
                Double ms = seen.get(b);
                rows.add(p.bookId() + "," + p.term() + "," + b + "," + (ms == null ? "timeout" : Stats.r(ms)));
                if (ms != null) {
                    perBackend.computeIfAbsent(b, k -> new ArrayList<>()).add(ms);
                    last = Math.max(last, ms);
                    first = Math.min(first, ms);
                }
            }
            if (seen.size() < backends.size()) {
                timedOut++;
            } else {
                lastMs.add(last);
                firstMs.add(first);
                measured++;
            }
        }

        summary.put("probes", Math.min(n, probes.size()));
        summary.put("measured", measured);
        summary.put("skipped", skipped);
        summary.put("timed_out", timedOut);
        summary.put("backends", backendsMax);
        summary.put("freshness_ms", stats(lastMs).toMap());
        summary.put("first_backend_ms", stats(firstMs).toMap());
        Map<String, Object> pb = new LinkedHashMap<>();
        perBackend.forEach((b, v) -> pb.put(b, stats(v).toMap()));
        summary.put("per_backend_ms", pb);
        out.csv("freshness.csv", "book_id,term,backend,visible_ms", rows);
        out.finish(summary);
        return summary;
    }

    /** Backend → ms from the job submission until that backend answered with the book. */
    static Map<String, Double> poll(Http http, List<String> backends, Probe p, String tag, long t0,
                                    int pollMs, long timeoutMs) throws InterruptedException {
        Map<String, Double> seen = new LinkedHashMap<>();
        int round = 0;
        while (seen.size() < backends.size() && (System.nanoTime() - t0) / 1_000_000 < timeoutMs) {
            for (String b : backends) {
                if (!seen.containsKey(b) && contains(http.get(searchUri(b, p), tag + "-p" + round), p.bookId())) {
                    seen.put(b, (System.nanoTime() - t0) / 1e6);
                }
            }
            round++;
            if (seen.size() < backends.size()) {
                Thread.sleep(pollMs);
            }
        }
        return seen;
    }

    private static boolean visibleAnywhere(Http http, List<String> backends, Probe p, String tag) {
        for (String b : backends) {
            if (contains(http.get(searchUri(b, p), tag + "-pre"), p.bookId())) {
                return true;
            }
        }
        return false;
    }

    static URI searchUri(String backend, Probe p) {
        return URI.create(SearchLoad.trimSlash(backend) + "/search?q="
                + URLEncoder.encode(p.term(), StandardCharsets.UTF_8) + "&limit=100");
    }

    /** The answer lists the book ({@code "book_id": N} in the results). */
    static boolean contains(Http.Reply r, long bookId) {
        return r.ok() && Pattern.compile("\"book_id\"\\s*:\\s*" + bookId + "(?!\\d)").matcher(r.body()).find();
    }

    static int created(String jobBody) {
        JsonElement c = JsonParser.parseString(jobBody).getAsJsonObject().get("created");
        return c == null ? -1 : c.getAsInt();
    }

    /** {@code GET /v1/health/service/<name>?passing&tag=<tag>}: http://address:port of every passing instance. */
    static List<String> fromConsul(Http http, String consul, String service, String tag) {
        Http.Reply r = http.get(URI.create(SearchLoad.trimSlash(consul) + "/v1/health/service/"
                + URLEncoder.encode(service, StandardCharsets.UTF_8) + "?passing&tag="
                + URLEncoder.encode(tag, StandardCharsets.UTF_8)), null);
        if (!r.ok()) {
            throw new IllegalStateException("consul answered " + r.status());
        }
        return parseConsul(r.body());
    }

    static List<String> parseConsul(String body) {
        List<String> urls = new ArrayList<>();
        JsonArray entries = JsonParser.parseString(body).getAsJsonArray();
        for (JsonElement e : entries) {
            JsonObject o = e.getAsJsonObject();
            JsonObject svc = o.getAsJsonObject("Service");
            String address = svc.get("Address").getAsString();
            if (address.isEmpty()) {
                address = o.getAsJsonObject("Node").get("Address").getAsString();
            }
            urls.add("http://" + address + ":" + svc.get("Port").getAsInt());
        }
        urls.sort(null);
        return urls;
    }

    static List<String> split(String list) {
        List<String> urls = new ArrayList<>();
        for (String s : list.split(",")) {
            if (!s.isBlank()) {
                urls.add(SearchLoad.trimSlash(s.trim()));
            }
        }
        return urls;
    }

    /** {@code book_id TAB term} per line, {@code #} comments allowed. */
    static List<Probe> readProbes(Path file) throws IOException {
        List<Probe> probes = new ArrayList<>();
        for (String raw : Files.readAllLines(file, StandardCharsets.UTF_8)) {
            String s = raw.strip();
            if (s.isEmpty() || s.startsWith("#")) {
                continue;
            }
            String[] f = s.split("\\s+", 2);
            if (f.length != 2) {
                throw new IllegalArgumentException(file + ": not 'book_id TAB term': '" + raw + "'");
            }
            probes.add(new Probe(Long.parseLong(f[0]), f[1].strip()));
        }
        if (probes.isEmpty()) {
            throw new IllegalArgumentException("no probes in " + file);
        }
        return probes;
    }

    private static Stats stats(List<Double> v) {
        return Stats.of(v.stream().mapToDouble(Double::doubleValue).toArray());
    }
}
