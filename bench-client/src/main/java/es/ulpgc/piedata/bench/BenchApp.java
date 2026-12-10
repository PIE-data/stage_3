package es.ulpgc.piedata.bench;

import java.util.Map;

/**
 * Load generator and measurement client for the benchmarks (Stage 3: issue #8, brief section 4).
 * It is not a service and is not deployed: it runs next to the deployed system and talks to it
 * only through its HTTP interfaces. Method and scripts: docs/BENCHMARK.md.
 *
 * <pre>
 * java -jar bench-client/target/bench-client.jar &lt;command&gt; --name value ...
 *   search      --url URL --queries FILE [--concurrency 1] [--warmup 10] [--duration 60] [--limit 10]
 *               [--timeout 30] [--expected FILE]
 *   ramp        --url URL --queries FILE [--steps 1,2,4,8,16,32,64] [--warmup 5] [--step-duration 30]
 *               [--max-error-rate 0.01] [--max-p95-ms 1000] [--min-gain 0.05] [--timeout 10] [--expected FILE]
 *   ingest      --admin URL [--manifest 1000] [--count all] [--backends URL,URL] [--poll-ms 1000]
 *               [--timeout 3600]
 *   freshness   --admin URL (--backends URL,URL | --consul URL [--service pie-worker] [--tag search]) --probes FILE
 *               [--n all] [--poll-ms 50] [--timeout 300]
 *   verify      --url URL --expected FILE [--limit 10]
 *   capture     --url URL --queries FILE --out FILE [--limit 10]
 *   probes      --datamart FILE --books FILE --out FILE [--n all]
 *   queries     --datamart FILE --out FILE [--n 300] [--seed 42] [--min-df 2]
 *   aggregate   --runs DIR --out FILE.csv
 * every measuring command (search, ramp, ingest, freshness, verify) also takes --out DIR (results folder),
 * [--label NAME] and [--run-id ID]; it writes summary.json and adds a row to runs.csv next to DIR
 * </pre>
 */
public final class BenchApp {

    private BenchApp() {
    }

    public static void main(String[] argv) throws Exception {
        if (argv.length == 0) {
            usage();
            System.exit(2);
        }
        Map<String, Object> result;
        try {
            Args args = new Args(argv, 1);
            result = switch (argv[0]) {
                case "search" -> SearchLoad.run(args);
                case "ramp" -> Ramp.run(args);
                case "ingest" -> Ingest.run(args);
                case "freshness" -> Freshness.run(args);
                case "verify" -> Equivalence.verify(args);
                case "capture" -> Equivalence.capture(args);
                case "probes" -> Probes.run(args);
                case "queries" -> QueryGenerator.run(args);
                case "aggregate" -> Aggregate.run(args);
                default -> throw new IllegalArgumentException("unknown command '" + argv[0] + "'");
            };
        } catch (IllegalArgumentException e) {
            System.err.println("error: " + e.getMessage());
            usage();
            System.exit(2);
            return;
        }
        System.out.println(Output.PRETTY.toJson(result));
        System.exit(0);
    }

    private static void usage() {
        System.err.println("usage: java -jar bench-client.jar search|ramp|ingest|freshness|verify|capture|probes|queries|aggregate --name value ...");
    }
}
