package es.ulpgc.piedata.bench;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Ramp to saturation: the {@code search} measurement repeated with growing concurrency
 * ({@code --steps 1,2,4,...}), each step with its own warm-up and window. The ramp stops after the
 * first step over {@code --max-error-rate} or {@code --max-p95-ms}.
 *
 * <p>Saturation point = the step with the highest throughput among the steps within both limits;
 * {@code knee_concurrency} = the first step after which more clients add less than
 * {@code --min-gain} (default 5 %) throughput. Output: {@code ramp.csv} (one row per step) and
 * {@code summary.json}.
 */
final class Ramp {

    private Ramp() {
    }

    static Map<String, Object> run(Args args) throws Exception {
        String base = SearchLoad.trimSlash(args.get("url"));
        List<String> queries = SearchLoad.readQueries(args.getPath("queries"));
        List<Integer> steps = parseSteps(args.get("steps", "1,2,4,8,16,32,64"));
        int warmupS = args.getInt("warmup", 5);
        int stepS = args.getInt("step-duration", 30);
        int limit = args.getInt("limit", 10);
        int timeoutS = args.getInt("timeout", 10);
        double maxErrorRate = args.getDouble("max-error-rate", 0.01);
        double maxP95 = args.getDouble("max-p95-ms", 1000);
        double minGain = args.getDouble("min-gain", 0.05);
        String expectedFile = args.get("expected", null);
        Output out = new Output(args.getPath("out"));
        Map<String, Object> summary = Output.head("ramp", args);
        args.rejectUnknown();
        if (stepS < 1 || warmupS < 0 || timeoutS < 1) {
            throw new IllegalArgumentException("step-duration and timeout must be >= 1, warmup >= 0");
        }
        Map<String, String> expected = expectedFile == null ? Map.of()
                : Equivalence.readExpected(java.nio.file.Path.of(expectedFile));

        Http http = new Http(Duration.ofSeconds(timeoutS));
        List<java.net.URI> uris = SearchLoad.uris(base, queries, limit);
        String runId = (String) summary.get("run_id");
        List<Map<String, Object>> results = new ArrayList<>();
        List<String> rows = new ArrayList<>();
        String stopReason = "all steps done";
        for (int c : steps) {
            SearchLoad.Plan plan = new SearchLoad.Plan(queries, uris, expected, c, warmupS, stepS, runId + "-s" + c);
            Map<String, Object> m = SearchLoad.metrics(SearchLoad.measure(http, plan), c, stepS);
            results.add(m);
            rows.add(row(m));
            String over = overLimit(m, maxErrorRate, maxP95);
            if (over != null) {
                stopReason = "concurrency " + c + ": " + over;
                break;
            }
        }

        summary.put("queries", queries.size());
        summary.put("verified", !expected.isEmpty());
        summary.put("steps_run", results.size());
        summary.put("stop_reason", stopReason);
        Map<String, Object> peak = peak(results, maxErrorRate, maxP95);
        summary.put("peak_concurrency", peak == null ? null : peak.get("concurrency"));
        summary.put("peak_qps", peak == null ? null : peak.get("throughput_qps"));
        summary.put("peak_p95_ms", peak == null ? null : p95(peak));
        summary.put("knee_concurrency", knee(results, minGain));
        summary.put("wrong_results", results.stream().mapToLong(m -> (Long) m.get("wrong_results")).sum());
        out.csv("ramp.csv", "concurrency,requests,errors,timeouts,wrong_results,throughput_qps,mean_ms,p50_ms,p95_ms,p99_ms,max_ms", rows);
        out.finish(summary);
        return summary;
    }

    static List<Integer> parseSteps(String s) {
        List<Integer> steps = new ArrayList<>();
        int previous = 0;
        for (String part : s.split(",")) {
            int c = Integer.parseInt(part.trim());
            if (c <= previous) {
                throw new IllegalArgumentException("steps must be positive and increasing: " + s);
            }
            steps.add(c);
            previous = c;
        }
        return steps;
    }

    /** Null when the step is within both limits, otherwise why it is not. */
    static String overLimit(Map<String, Object> m, double maxErrorRate, double maxP95) {
        double errorRate = ((Number) m.get("error_rate")).doubleValue();
        if (errorRate > maxErrorRate) {
            return String.format(Locale.ROOT, "error rate %.3f > %.3f", errorRate, maxErrorRate);
        }
        Double p95 = p95(m);
        if (p95 == null) {
            return "no successful request";
        }
        if (p95 > maxP95) {
            return String.format(Locale.ROOT, "p95 %.1f ms > %.1f ms", p95, maxP95);
        }
        return null;
    }

    /** The step within the limits with the highest throughput, or null if none is. */
    static Map<String, Object> peak(List<Map<String, Object>> steps, double maxErrorRate, double maxP95) {
        Map<String, Object> best = null;
        for (Map<String, Object> m : steps) {
            if (overLimit(m, maxErrorRate, maxP95) == null
                    && (best == null || qps(m) > qps(best))) {
                best = m;
            }
        }
        return best;
    }

    /** First step whose next step adds less than {@code minGain} (relative) throughput; null if none. */
    static Integer knee(List<Map<String, Object>> steps, double minGain) {
        for (int i = 0; i + 1 < steps.size(); i++) {
            double now = qps(steps.get(i));
            double next = qps(steps.get(i + 1));
            if (now > 0 && (next - now) / now < minGain) {
                return (Integer) steps.get(i).get("concurrency");
            }
        }
        return null;
    }

    private static double qps(Map<String, Object> m) {
        Object v = m.get("throughput_qps");
        return v == null ? 0 : ((Number) v).doubleValue();
    }

    @SuppressWarnings("unchecked")
    private static Double p95(Map<String, Object> m) {
        Object v = ((Map<String, Object>) m.get("latency_ms")).get("p95");
        return v == null ? null : ((Number) v).doubleValue();
    }

    @SuppressWarnings("unchecked")
    private static String row(Map<String, Object> m) {
        Map<String, Object> lat = (Map<String, Object>) m.get("latency_ms");
        List<Object> cells = new ArrayList<>(List.of(m.get("concurrency"), m.get("requests"), m.get("errors"),
                m.get("timeouts"), m.get("wrong_results"), String.valueOf(m.get("throughput_qps"))));
        for (String k : List.of("mean", "p50", "p95", "p99", "max")) {
            Object v = lat.get(k);
            cells.add(v == null ? "" : v);
        }
        StringBuilder sb = new StringBuilder();
        for (Object o : cells) {
            if (sb.length() > 0) {
                sb.append(',');
            }
            sb.append(o);
        }
        return sb.toString();
    }

    /** Package-private for tests: one step summary as {@link SearchLoad#metrics} builds it. */
    static Map<String, Object> step(int concurrency, double qps, double p95, double errorRate) {
        Map<String, Object> lat = new LinkedHashMap<>();
        lat.put("p95", p95);
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("concurrency", concurrency);
        m.put("throughput_qps", qps);
        m.put("error_rate", errorRate);
        m.put("latency_ms", lat);
        return m;
    }
}
