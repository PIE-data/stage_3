package es.ulpgc.piedata.bench;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Query equivalence before speed (issue #8): {@code capture} stores, for every query, the SHA-256
 * of the body answered by a reference deployment; {@code verify} sends every query once to another
 * deployment (or backend) and lists the queries whose answer differs. Design A and design B must
 * give byte-identical answers on the same logical index state, as in Stage 2.
 *
 * <p>Expected file: one line per query, {@code sha256 TAB total TAB query line}.
 */
final class Equivalence {

    private Equivalence() {
    }

    static Map<String, Object> capture(Args args) throws IOException {
        String base = args.get("url");
        List<String> queries = SearchLoad.readQueries(args.getPath("queries"));
        int limit = args.getInt("limit", 10);
        Path out = args.getPath("out");
        args.rejectUnknown();

        Http http = new Http(Duration.ofSeconds(30));
        List<URI> uris = SearchLoad.uris(base, queries, limit);
        StringBuilder sb = new StringBuilder("# sha256\ttotal\tquery (captured from " + base + ", limit=" + limit + ")\n");
        for (int i = 0; i < queries.size(); i++) {
            String line = queries.get(i);
            if (line.contains("\t")) {
                throw new IllegalArgumentException("query with a tab: '" + line + "'");
            }
            Http.Reply r = http.get(uris.get(i), "capture-" + i);
            if (!r.ok()) {
                throw new IllegalStateException("reference answered " + r.status() + " to '" + line + "'");
            }
            sb.append(Http.sha256(r.body())).append('\t').append(SearchLoad.total(r.body())).append('\t')
                    .append(line).append('\n');
        }
        Path parent = out.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Files.writeString(out, sb.toString(), StandardCharsets.UTF_8);
        return Map.of("queries", queries.size(), "reference", base, "out", out.toString());
    }

    static Map<String, Object> verify(Args args) throws IOException {
        String base = args.get("url");
        Path expectedFile = args.getPath("expected");
        int limit = args.getInt("limit", 10);
        Output out = new Output(args.getPath("out"));
        Map<String, Object> summary = Output.head("verify", args);
        args.rejectUnknown();

        Map<String, String> expected = readExpected(expectedFile);
        List<String> queries = new ArrayList<>(expected.keySet());
        Http http = new Http(Duration.ofSeconds(30));
        List<URI> uris = SearchLoad.uris(base, queries, limit);
        List<String> rows = new ArrayList<>();
        int same = 0;
        for (int i = 0; i < queries.size(); i++) {
            String line = queries.get(i);
            Http.Reply r = http.get(uris.get(i), summary.get("run_id") + "-q" + i);
            boolean ok = r.ok() && expected.get(line).equals(Http.sha256(r.body()));
            if (ok) {
                same++;
            } else {
                rows.add(csv(line) + "," + r.status() + "," + (r.ok() ? SearchLoad.total(r.body()) : -1) + ","
                        + (r.servedBy() == null ? "" : r.servedBy()));
            }
        }
        summary.put("queries", queries.size());
        summary.put("identical", same);
        summary.put("different", queries.size() - same);
        out.csv("differences.csv", "query,status,total,served_by", rows);
        out.finish(summary);
        return summary;
    }

    /** query line → expected SHA-256, in file order. */
    static Map<String, String> readExpected(Path file) throws IOException {
        Map<String, String> m = new LinkedHashMap<>();
        for (String raw : Files.readAllLines(file, StandardCharsets.UTF_8)) {
            if (raw.isBlank() || raw.startsWith("#")) {
                continue;
            }
            String[] f = raw.split("\t", 3);
            if (f.length != 3 || f[0].length() != 64) {
                throw new IllegalArgumentException(file + ": not 'sha256 TAB total TAB query': '" + raw + "'");
            }
            m.put(f[2].strip(), f[0]);
        }
        if (m.isEmpty()) {
            throw new IllegalArgumentException("no expected answers in " + file);
        }
        return m;
    }

    private static String csv(String s) {
        return "\"" + s.replace("\"", "\"\"") + "\"";
    }
}
