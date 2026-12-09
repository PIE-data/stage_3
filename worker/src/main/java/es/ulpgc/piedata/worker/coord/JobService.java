package es.ulpgc.piedata.worker.coord;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Replaces the Stage 2 feeder (docs/COORDINATION.md §5): turns a manifest of Gutenberg ids into
 * {@code crawl} tasks. Books that already have a crawl task (done or in progress) are skipped, so
 * submitting the same manifest twice creates nothing new.
 */
public final class JobService {

    private static final Logger LOG = LoggerFactory.getLogger(JobService.class);
    public static final String MAP = "jobs";
    static final int MAX_IDS = 1000;
    private static final DateTimeFormatter ID_TIME = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss");

    private final IMap<String, Job> jobs;
    private final TaskStore tasks;
    private final Path corpusDir;
    private final String node;
    private final String worker;

    public JobService(HazelcastInstance hz, TaskStore tasks, Path corpusDir, String node, String worker) {
        this.jobs = hz.getMap(MAP);
        this.tasks = tasks;
        this.corpusDir = corpusDir;
        this.node = node;
        this.worker = worker;
    }

    /**
     * @param manifest {@code 100}, {@code 1000}, {@code 10000} (files {@code manifest_N.txt} in
     *                 {@code corpus.dir}) or a path to a file with one id per line
     * @param count    first {@code count} ids only, or null for all
     */
    public Job submit(String manifest, Integer count) throws IOException {
        Path file = resolve(manifest);
        List<Long> ids = read(file);
        if (count != null) {
            if (count <= 0) {
                throw new IllegalArgumentException("count must be positive");
            }
            ids = ids.subList(0, Math.min(count, ids.size()));
        }
        return create(ids, file.toString());
    }

    /**
     * A job for the given books, without a manifest file: used by the freshness benchmark (#8),
     * which submits one book and measures when it becomes searchable.
     *
     * @param idList comma-separated Gutenberg ids, e.g. {@code 1342,84}
     */
    public Job submitIds(String idList) {
        return create(parseIds(idList), "ids:" + idList.strip());
    }

    static List<Long> parseIds(String idList) {
        List<Long> ids = new ArrayList<>();
        for (String part : idList.split(",")) {
            String s = part.strip();
            if (s.isEmpty()) {
                continue;
            }
            try {
                long id = Long.parseLong(s);
                if (id <= 0) {
                    throw new NumberFormatException();
                }
                ids.add(id);
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("not a book id: '" + s + "'");
            }
        }
        if (ids.isEmpty()) {
            throw new IllegalArgumentException("ids is empty");
        }
        if (ids.size() > MAX_IDS) {
            throw new IllegalArgumentException("at most " + MAX_IDS + " ids per request");
        }
        return ids;
    }

    private Job create(List<Long> ids, String source) {
        String jobId = "job-" + ZonedDateTime.now(ZoneOffset.UTC).format(ID_TIME) + "-"
                + Integer.toHexString(ThreadLocalRandom.current().nextInt(0x1000, 0x10000));
        int created = 0;
        for (long id : ids) {
            if (tasks.create(TaskType.CRAWL, id, jobId)) {
                created++;
            }
        }
        Job job = new Job(jobId, source, ids.size(), created, node, worker, System.currentTimeMillis());
        jobs.set(jobId, job);
        LOG.info("job {}: {} crawl task(s) created from {} ({} already present)",
                jobId, created, source, ids.size() - created);
        return job;
    }

    public Optional<Job> get(String jobId) {
        return Optional.ofNullable(jobs.get(jobId));
    }

    Path resolve(String manifest) {
        String m = manifest == null || manifest.isBlank() ? "100" : manifest.trim();
        return m.matches("\\d+") ? corpusDir.resolve("manifest_" + m + ".txt") : Path.of(m);
    }

    static List<Long> read(Path file) throws IOException {
        List<Long> ids = new ArrayList<>();
        List<String> lines;
        try {
            lines = Files.readAllLines(file);
        } catch (NoSuchFileException e) {
            throw new IllegalArgumentException("manifest not found: " + file);
        }
        for (String line : lines) {
            String s = line.trim();
            if (s.isEmpty() || s.startsWith("#")) {
                continue;
            }
            try {
                ids.add(Long.parseLong(s));
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("manifest " + file + ": not a book id: '" + s + "'");
            }
        }
        return ids;
    }
}
