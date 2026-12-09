package es.ulpgc.piedata.bench;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/** Result files of one run: {@code summary.json} plus CSV files, all in one folder. */
final class Output {

    static final Gson PRETTY = new GsonBuilder().setPrettyPrinting().serializeNulls()
            .disableHtmlEscaping().serializeSpecialFloatingPointValues().create();

    private final Path dir;

    Output(Path dir) {
        this.dir = dir;
        try {
            Files.createDirectories(dir);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    Path dir() {
        return dir;
    }

    void csv(String name, String header, List<String> rows) {
        StringBuilder sb = new StringBuilder(header).append('\n');
        for (String row : rows) {
            sb.append(row).append('\n');
        }
        write(name, sb.toString());
    }

    void json(String name, Object value) {
        write(name, PRETTY.toJson(value) + "\n");
    }

    void write(String name, String content) {
        try {
            Files.writeString(dir.resolve(name), content, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static final DateTimeFormatter RUN_TIME = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss");

    /**
     * Common head of every summary: run id, what was run, when, and on which client host. The run
     * id is {@code --run-id} or {@code <label>-<UTC time>-<4 hex>}; it prefixes every
     * {@code X-Request-ID} of the run, so server logs can be matched to the run.
     */
    static Map<String, Object> head(String kind, Args args) {
        Map<String, Object> m = new LinkedHashMap<>();
        String label = args.get("label", kind);
        m.put("run_id", args.get("run-id", newRunId(label)));
        m.put("kind", kind);
        m.put("label", label);
        m.put("started_at", Instant.now().truncatedTo(ChronoUnit.SECONDS).toString());
        m.put("options", args.used());
        Map<String, Object> host = new LinkedHashMap<>();
        host.put("cpus", Runtime.getRuntime().availableProcessors());
        host.put("client_max_heap_mb", Runtime.getRuntime().maxMemory() / 1024 / 1024);
        host.put("os", System.getProperty("os.name") + " " + System.getProperty("os.version"));
        host.put("java", System.getProperty("java.runtime.version"));
        m.put("client_host", host);
        return m;
    }

    static String newRunId(String label) {
        String safe = label.replaceAll("[^A-Za-z0-9._-]", "_");
        return safe + "-" + ZonedDateTime.now(ZoneOffset.UTC).format(RUN_TIME) + "-"
                + Integer.toHexString(ThreadLocalRandom.current().nextInt(0x1000, 0x10000));
    }

    /**
     * Appends {@code run_id,kind,label,started_at,dir} to {@code runs.csv} in the parent folder of
     * the run: the index from run ids to result folders (and then to figures in the report).
     */
    void register(Map<String, Object> summary) {
        Path parent = dir.toAbsolutePath().getParent();
        if (parent == null) {
            return;
        }
        Path index = parent.resolve("runs.csv");
        String row = summary.get("run_id") + "," + summary.get("kind") + "," + summary.get("label") + ","
                + summary.get("started_at") + "," + dir.getFileName() + "\n";
        try {
            synchronized (Output.class) {
                if (!Files.exists(index)) {
                    Files.writeString(index, "run_id,kind,label,started_at,dir\n", StandardCharsets.UTF_8);
                }
                Files.writeString(index, row, StandardCharsets.UTF_8, StandardOpenOption.APPEND);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Writes {@code summary.json} and registers the run in {@code runs.csv}. */
    void finish(Map<String, Object> summary) {
        json("summary.json", summary);
        register(summary);
    }
}
