package es.ulpgc.piedata.worker.coord;

import java.io.Serial;
import java.io.Serializable;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * One entry of the {@code tasks} map (docs/COORDINATION.md §3.1). Immutable: every state change
 * builds a new value inside an EntryProcessor on the partition owner.
 *
 * <p>{@code type} and {@code state} are plain strings with getters so that Hazelcast predicates
 * and indexes ({@code state}, {@code type}, {@code jobId}) can read them by reflection.
 */
public final class Task implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    public static final String PENDING = "PENDING";
    public static final String CLAIMED = "CLAIMED";
    public static final String DONE = "DONE";
    public static final String FAILED = "FAILED";

    private final String taskId;
    private final String type;
    private final long bookId;
    private final String jobId;
    private final String state;
    private final String ownerNode;
    private final String ownerWorker;
    private final long leaseUntilMs;
    private final int attempt;
    private final long createdAtMs;
    private final long updatedAtMs;
    private final String lastError;

    private Task(String taskId, String type, long bookId, String jobId, String state, String ownerNode,
                 String ownerWorker, long leaseUntilMs, int attempt, long createdAtMs, long updatedAtMs,
                 String lastError) {
        this.taskId = taskId;
        this.type = type;
        this.bookId = bookId;
        this.jobId = jobId;
        this.state = state;
        this.ownerNode = ownerNode;
        this.ownerWorker = ownerWorker;
        this.leaseUntilMs = leaseUntilMs;
        this.attempt = attempt;
        this.createdAtMs = createdAtMs;
        this.updatedAtMs = updatedAtMs;
        this.lastError = lastError;
    }

    public static Task pending(TaskType type, long bookId, String jobId, long nowMs) {
        return new Task(type.key(bookId), type.id(), bookId, jobId, PENDING, null, null, 0, 0, nowMs, nowMs, null);
    }

    /** PENDING -> CLAIMED by a worker; the attempt number is the fencing token of this claim. */
    Task claimed(String node, String worker, long nowMs, long leaseMs) {
        return new Task(taskId, type, bookId, jobId, CLAIMED, node, worker, nowMs + leaseMs, attempt + 1,
                createdAtMs, nowMs, lastError);
    }

    Task renewed(long nowMs, long leaseMs) {
        return new Task(taskId, type, bookId, jobId, state, ownerNode, ownerWorker, nowMs + leaseMs, attempt,
                createdAtMs, nowMs, lastError);
    }

    /** New state after the claim ends; the last owner is kept as evidence of who ran it. */
    Task finished(String newState, long nowMs, String error) {
        return new Task(taskId, type, bookId, jobId, newState, ownerNode, ownerWorker, 0, attempt,
                createdAtMs, nowMs, error == null ? lastError : error);
    }

    public boolean ownedBy(String worker, int attemptNumber) {
        return CLAIMED.equals(state) && worker.equals(ownerWorker) && attempt == attemptNumber;
    }

    public String getTaskId() {
        return taskId;
    }

    public String getType() {
        return type;
    }

    public long getBookId() {
        return bookId;
    }

    public String getJobId() {
        return jobId;
    }

    public String getState() {
        return state;
    }

    public String getOwnerNode() {
        return ownerNode;
    }

    public String getOwnerWorker() {
        return ownerWorker;
    }

    public long getLeaseUntilMs() {
        return leaseUntilMs;
    }

    public int getAttempt() {
        return attempt;
    }

    public long getCreatedAtMs() {
        return createdAtMs;
    }

    public long getUpdatedAtMs() {
        return updatedAtMs;
    }

    public String getLastError() {
        return lastError;
    }

    /** JSON view (snake_case, ISO 8601 times) for the admin routes. */
    public Map<String, Object> toMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("task_id", taskId);
        m.put("type", type);
        m.put("book_id", bookId);
        m.put("job_id", jobId);
        m.put("state", state);
        m.put("owner_node", ownerNode);
        m.put("owner_worker", ownerWorker);
        m.put("lease_until", leaseUntilMs == 0 ? null : Instant.ofEpochMilli(leaseUntilMs).toString());
        m.put("attempt", attempt);
        m.put("created_at", Instant.ofEpochMilli(createdAtMs).toString());
        m.put("updated_at", Instant.ofEpochMilli(updatedAtMs).toString());
        m.put("last_error", lastError);
        return m;
    }

    @Override
    public String toString() {
        return taskId + "[" + state + ", attempt " + attempt + ", owner " + ownerNode + "/" + ownerWorker + "]";
    }
}
