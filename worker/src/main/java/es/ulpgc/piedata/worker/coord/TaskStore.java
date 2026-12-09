package es.ulpgc.piedata.worker.coord;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.query.Predicate;
import com.hazelcast.query.Predicates;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Access to the {@code tasks} map for one worker (docs/COORDINATION.md §3). Every state change
 * goes through an EntryProcessor of {@link TaskProcessors}; this class never does
 * read-modify-write from the caller side.
 */
public final class TaskStore {

    private static final Logger LOG = LoggerFactory.getLogger(TaskStore.class);
    public static final String MAP = "tasks";
    static final String MDC_TASK = "task_id";

    private final IMap<String, Task> map;
    private final TaskSettings settings;
    private final String node;
    private final String worker;

    public TaskStore(HazelcastInstance hz, TaskSettings settings, String node, String worker) {
        this.map = hz.getMap(MAP);
        this.settings = settings;
        this.node = node;
        this.worker = worker;
    }

    public TaskSettings settings() {
        return settings;
    }

    /** Creates a PENDING task unless one already exists for this book and type. */
    public boolean create(TaskType type, long bookId, String jobId) {
        return map.putIfAbsent(type.key(bookId), Task.pending(type, bookId, jobId, now())) == null;
    }

    public Optional<Task> get(String taskId) {
        return Optional.ofNullable(map.get(taskId));
    }

    public Optional<Task> get(TaskType type, long bookId) {
        return get(type.key(bookId));
    }

    /**
     * Claims one PENDING task of this type: first among the entries this member owns (cheap, no
     * network), then anywhere in the cluster. Losing a race against another worker is normal.
     */
    public Optional<Task> claim(TaskType type) {
        Predicate<String, Task> pending = Predicates.and(
                Predicates.equal("type", type.id()), Predicates.equal("state", Task.PENDING));
        for (boolean local : new boolean[]{true, false}) {
            List<String> keys = new ArrayList<>(local ? map.localKeySet(pending) : map.keySet(pending));
            Collections.shuffle(keys);   // spread concurrent workers over different tasks
            for (String key : keys.subList(0, Math.min(keys.size(), settings.claimBatch()))) {
                Task claimed = map.executeOnKey(key, new TaskProcessors.Claim(node, worker, now(), settings.leaseMs()));
                if (claimed != null) {
                    MDC.put(MDC_TASK, claimed.getTaskId());
                    try {
                        LOG.info("claimed {} attempt {} (book {}, job {}){}", claimed.getTaskId(), claimed.getAttempt(),
                                claimed.getBookId(), claimed.getJobId(),
                                claimed.getAttempt() > 1 ? ", taking over after: " + claimed.getLastError() : "");
                    } finally {
                        MDC.remove(MDC_TASK);
                    }
                    return Optional.of(claimed);
                }
            }
        }
        return Optional.empty();
    }

    /** True if the lease was extended; false if this worker no longer owns the claim. */
    public boolean renew(Task claimed) {
        return Boolean.TRUE.equals(map.executeOnKey(claimed.getTaskId(),
                new TaskProcessors.Renew(worker, claimed.getAttempt(), now(), settings.leaseMs())));
    }

    TaskProcessors.Outcome complete(Task claimed) {
        return map.executeOnKey(claimed.getTaskId(), TaskProcessors.Finish.done(worker, claimed.getAttempt(), now()));
    }

    TaskProcessors.Outcome fail(Task claimed, String error, boolean permanent) {
        return map.executeOnKey(claimed.getTaskId(), TaskProcessors.Finish.failed(
                worker, claimed.getAttempt(), now(), error, permanent, settings.maxAttempts()));
    }

    public enum Outcome { DONE, RETRY, FAILED, REJECTED }

    public Outcome completeTask(Task claimed, long elapsedMs) {
        Objects.requireNonNull(claimed, "claimed task must not be null");
        TaskProcessors.Outcome outcome = complete(claimed);
        logTaskOutcome(claimed, outcome, null, Math.max(0L, elapsedMs));
        return Outcome.valueOf(outcome.name());
    }

    public Outcome failTask(Task claimed, String error, boolean permanent, long elapsedMs) {
        Objects.requireNonNull(claimed, "claimed task must not be null");
        String reason = (error == null || error.isBlank()) ? "task failed" : error;
        TaskProcessors.Outcome outcome = fail(claimed, reason, permanent);
        logTaskOutcome(claimed, outcome, reason, Math.max(0L, elapsedMs));
        return Outcome.valueOf(outcome.name());
    }

    private static void logTaskOutcome(Task task, TaskProcessors.Outcome outcome, String error, long elapsedMs) {
        MDC.put(MDC_TASK, task.getTaskId());
        try {
            switch (outcome) {
                case DONE -> LOG.info("completed {} attempt {} in {} ms", task.getTaskId(), task.getAttempt(), elapsedMs);
                case RETRY -> LOG.warn("failed {} attempt {} after {} ms, will be retried: {}",
                        task.getTaskId(), task.getAttempt(), elapsedMs, error);
                case FAILED -> LOG.error("failed {} permanently at attempt {}: {}",
                        task.getTaskId(), task.getAttempt(), error);
                case REJECTED -> LOG.warn("result of {} attempt {} rejected: the lease had expired and the task was re-claimed",
                        task.getTaskId(), task.getAttempt());
            }
        } finally {
            MDC.remove(MDC_TASK);
        }
    }

    /**
     * Reaper step on the entries this member owns: CLAIMED tasks with an expired lease go back to
     * PENDING (or FAILED after the last attempt). Returns how many were requeued or failed.
     */
    public int expireLeases() {
        Predicate<String, Task> claimed = Predicates.equal("state", Task.CLAIMED);
        int count = 0;
        for (String key : map.localKeySet(claimed)) {
            Task expired = map.executeOnKey(key, new TaskProcessors.Expire(now(), settings.maxAttempts()));
            if (expired != null) {
                count++;
                MDC.put(MDC_TASK, key);
                try {
                    LOG.warn("lease expired, {} (owner {}/{}, attempt {})",
                            expired.getAttempt() >= settings.maxAttempts() ? "failed after the last attempt" : "requeued",
                            expired.getOwnerNode(), expired.getOwnerWorker(), expired.getAttempt());
                } finally {
                    MDC.remove(MDC_TASK);
                }
            }
        }
        return count;
    }

    /** Counts per type and state, for one job or (jobId null) for every task. */
    public Map<String, Map<String, Long>> summary(String jobId) {
        Collection<Task> tasks = jobId == null ? map.values() : map.values(Predicates.equal("jobId", jobId));
        Map<String, Map<String, Long>> out = new TreeMap<>();
        for (Task t : tasks) {
            out.computeIfAbsent(t.getType(), k -> new TreeMap<>()).merge(t.getState(), 1L, Long::sum);
        }
        return out;
    }

    public int size() {
        return map.size();
    }

    private static long now() {
        return System.currentTimeMillis();
    }
}
