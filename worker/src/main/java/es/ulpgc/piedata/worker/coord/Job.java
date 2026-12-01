package es.ulpgc.piedata.worker.coord;

import java.io.Serial;
import java.io.Serializable;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/** A request to crawl (and then index) the books of a manifest, in the {@code jobs} map. */
public final class Job implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    private final String jobId;
    private final String manifest;
    private final int requested;
    private final int created;
    private final String createdByNode;
    private final String createdByWorker;
    private final long createdAtMs;

    public Job(String jobId, String manifest, int requested, int created, String createdByNode,
               String createdByWorker, long createdAtMs) {
        this.jobId = jobId;
        this.manifest = manifest;
        this.requested = requested;
        this.created = created;
        this.createdByNode = createdByNode;
        this.createdByWorker = createdByWorker;
        this.createdAtMs = createdAtMs;
    }

    public String getJobId() {
        return jobId;
    }

    public int getRequested() {
        return requested;
    }

    public int getCreated() {
        return created;
    }

    public Map<String, Object> toMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("job_id", jobId);
        m.put("manifest", manifest);
        m.put("requested", requested);
        m.put("created", created);
        m.put("already_present", requested - created);
        m.put("created_by_node", createdByNode);
        m.put("created_by_worker", createdByWorker);
        m.put("created_at", Instant.ofEpochMilli(createdAtMs).toString());
        return m;
    }
}
