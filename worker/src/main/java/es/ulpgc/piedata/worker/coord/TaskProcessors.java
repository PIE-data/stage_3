package es.ulpgc.piedata.worker.coord;

import com.hazelcast.map.EntryProcessor;

import java.io.Serial;
import java.util.Map;

/**
 * The state transitions of docs/COORDINATION.md §3.2. Each one runs on the member that owns the
 * task's partition, so it is atomic with respect to every other transition of that task.
 *
 * <p>The current time is passed in by the caller, never read inside {@code process}: Hazelcast
 * runs the same processor again on the backup copy, and both runs must produce the same value.
 */
final class TaskProcessors {

    private TaskProcessors() {
    }

    /** Result of a completion or failure report. */
    enum Outcome { DONE, RETRY, FAILED, REJECTED }

    /** PENDING -> CLAIMED. Returns the claimed task, or null if someone else has it. */
    static final class Claim implements EntryProcessor<String, Task, Task> {
        @Serial
        private static final long serialVersionUID = 1L;
        private final String node;
        private final String worker;
        private final long nowMs;
        private final long leaseMs;

        Claim(String node, String worker, long nowMs, long leaseMs) {
            this.node = node;
            this.worker = worker;
            this.nowMs = nowMs;
            this.leaseMs = leaseMs;
        }

        @Override
        public Task process(Map.Entry<String, Task> entry) {
            Task t = entry.getValue();
            if (t == null || !Task.PENDING.equals(t.getState())) {
                return null;
            }
            Task claimed = t.claimed(node, worker, nowMs, leaseMs);
            entry.setValue(claimed);
            return claimed;
        }
    }

    /** Extends the lease if the caller still owns this attempt. */
    static final class Renew implements EntryProcessor<String, Task, Boolean> {
        @Serial
        private static final long serialVersionUID = 1L;
        private final String worker;
        private final int attempt;
        private final long nowMs;
        private final long leaseMs;

        Renew(String worker, int attempt, long nowMs, long leaseMs) {
            this.worker = worker;
            this.attempt = attempt;
            this.nowMs = nowMs;
            this.leaseMs = leaseMs;
        }

        @Override
        public Boolean process(Map.Entry<String, Task> entry) {
            Task t = entry.getValue();
            if (t == null || !t.ownedBy(worker, attempt)) {
                return Boolean.FALSE;
            }
            entry.setValue(t.renewed(nowMs, leaseMs));
            return Boolean.TRUE;
        }
    }

    /**
     * Ends a claim: success, transient failure (back to PENDING, or FAILED after the last allowed
     * attempt) or permanent failure. Rejected if the caller no longer owns this attempt (fencing):
     * a worker whose lease expired cannot overwrite the result of the new owner.
     */
    static final class Finish implements EntryProcessor<String, Task, Outcome> {
        @Serial
        private static final long serialVersionUID = 1L;
        private final String worker;
        private final int attempt;
        private final long nowMs;
        private final boolean success;
        private final boolean permanent;
        private final String error;
        private final int maxAttempts;

        private Finish(String worker, int attempt, long nowMs, boolean success, boolean permanent,
                       String error, int maxAttempts) {
            this.worker = worker;
            this.attempt = attempt;
            this.nowMs = nowMs;
            this.success = success;
            this.permanent = permanent;
            this.error = error;
            this.maxAttempts = maxAttempts;
        }

        static Finish done(String worker, int attempt, long nowMs) {
            return new Finish(worker, attempt, nowMs, true, false, null, 0);
        }

        static Finish failed(String worker, int attempt, long nowMs, String error, boolean permanent, int maxAttempts) {
            return new Finish(worker, attempt, nowMs, false, permanent, error, maxAttempts);
        }

        @Override
        public Outcome process(Map.Entry<String, Task> entry) {
            Task t = entry.getValue();
            if (t == null || !t.ownedBy(worker, attempt)) {
                return Outcome.REJECTED;
            }
            if (success) {
                entry.setValue(t.finished(Task.DONE, nowMs, null));
                return Outcome.DONE;
            }
            if (permanent || t.getAttempt() >= maxAttempts) {
                entry.setValue(t.finished(Task.FAILED, nowMs, error));
                return Outcome.FAILED;
            }
            entry.setValue(t.finished(Task.PENDING, nowMs, error));
            return Outcome.RETRY;
        }
    }

    /**
     * Reaper step: a CLAIMED task whose lease ended before {@code nowMs} goes back to PENDING
     * (or FAILED after the last allowed attempt). Returns the expired task, or null if nothing
     * changed.
     */
    static final class Expire implements EntryProcessor<String, Task, Task> {
        @Serial
        private static final long serialVersionUID = 1L;
        private final long nowMs;
        private final int maxAttempts;

        Expire(long nowMs, int maxAttempts) {
            this.nowMs = nowMs;
            this.maxAttempts = maxAttempts;
        }

        @Override
        public Task process(Map.Entry<String, Task> entry) {
            Task t = entry.getValue();
            if (t == null || !Task.CLAIMED.equals(t.getState()) || t.getLeaseUntilMs() >= nowMs) {
                return null;
            }
            String reason = "lease expired (owner " + t.getOwnerNode() + "/" + t.getOwnerWorker()
                    + ", attempt " + t.getAttempt() + ")";
            String next = t.getAttempt() >= maxAttempts ? Task.FAILED : Task.PENDING;
            entry.setValue(t.finished(next, nowMs, reason));
            return t;
        }
    }
}
