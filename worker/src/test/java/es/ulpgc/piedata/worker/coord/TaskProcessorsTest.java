package es.ulpgc.piedata.worker.coord;

import org.junit.jupiter.api.Test;

import java.util.AbstractMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The state machine of docs/COORDINATION.md §3.2, without a cluster. */
class TaskProcessorsTest {

    private static final long LEASE = 1_000;

    private static Map.Entry<String, Task> entry(Task t) {
        return new AbstractMap.SimpleEntry<>(t.getTaskId(), t);
    }

    private static Map.Entry<String, Task> claimedBy(String worker, long now) {
        Map.Entry<String, Task> e = entry(Task.pending(TaskType.CRAWL, 1342, "job-1", 0));
        assertNotNull(new TaskProcessors.Claim("node-a", worker, now, LEASE).process(e));
        return e;
    }

    @Test
    void onlyAPendingTaskCanBeClaimedAndEachClaimIsANewAttempt() {
        Map.Entry<String, Task> e = claimedBy("w1", 100);
        assertEquals(Task.CLAIMED, e.getValue().getState());
        assertEquals("w1", e.getValue().getOwnerWorker());
        assertEquals(1, e.getValue().getAttempt());
        assertEquals(1_100, e.getValue().getLeaseUntilMs());

        assertNull(new TaskProcessors.Claim("node-b", "w2", 200, LEASE).process(e), "already claimed");
        assertEquals("w1", e.getValue().getOwnerWorker());
    }

    @Test
    void renewalAndCompletionNeedTheSameOwnerAndAttempt() {
        Map.Entry<String, Task> e = claimedBy("w1", 100);
        Task mine = e.getValue();

        assertTrue(new TaskProcessors.Renew("w1", 1, 500, LEASE).process(e));
        assertEquals(1_500, e.getValue().getLeaseUntilMs());
        assertFalse(new TaskProcessors.Renew("w2", 1, 600, LEASE).process(e), "not the owner");
        assertFalse(new TaskProcessors.Renew("w1", 2, 600, LEASE).process(e), "not this attempt");

        assertEquals(TaskProcessors.Outcome.DONE,
                TaskProcessors.Finish.done("w1", mine.getAttempt(), 700).process(e));
        assertEquals(Task.DONE, e.getValue().getState());
        assertEquals("w1", e.getValue().getOwnerWorker(), "last owner kept as evidence");
        assertEquals(TaskProcessors.Outcome.REJECTED,
                TaskProcessors.Finish.done("w1", mine.getAttempt(), 800).process(e), "already finished");
    }

    @Test
    void expiredLeaseIsRequeuedAndTheOldOwnerIsFencedOff() {
        Map.Entry<String, Task> e = claimedBy("w1", 100);           // lease until 1100
        assertNull(new TaskProcessors.Expire(1_000, 5).process(e), "lease still valid");

        Task expired = new TaskProcessors.Expire(1_200, 5).process(e);
        assertNotNull(expired);
        assertEquals(Task.PENDING, e.getValue().getState());
        assertTrue(e.getValue().getLastError().contains("lease expired"));

        assertNotNull(new TaskProcessors.Claim("node-b", "w2", 1_300, LEASE).process(e));
        assertEquals(2, e.getValue().getAttempt());
        // w1 wakes up and reports: rejected, w2's claim is untouched.
        assertEquals(TaskProcessors.Outcome.REJECTED, TaskProcessors.Finish.done("w1", 1, 1_400).process(e));
        assertEquals("w2", e.getValue().getOwnerWorker());
        assertEquals(TaskProcessors.Outcome.DONE, TaskProcessors.Finish.done("w2", 2, 1_500).process(e));
    }

    @Test
    void transientFailuresAreRetriedUntilTheLastAttemptPermanentOnesStopAtOnce() {
        Map.Entry<String, Task> e = entry(Task.pending(TaskType.INDEX, 7, "job-1", 0));
        for (int attempt = 1; attempt <= 3; attempt++) {
            assertNotNull(new TaskProcessors.Claim("n", "w", attempt * 10L, LEASE).process(e));
            TaskProcessors.Outcome o = TaskProcessors.Finish.failed("w", attempt, attempt * 10L + 1, "timeout", false, 3).process(e);
            assertEquals(attempt < 3 ? TaskProcessors.Outcome.RETRY : TaskProcessors.Outcome.FAILED, o);
        }
        assertEquals(Task.FAILED, e.getValue().getState());
        assertEquals("timeout", e.getValue().getLastError());

        Map.Entry<String, Task> p = claimedBy("w", 0);
        assertEquals(TaskProcessors.Outcome.FAILED,
                TaskProcessors.Finish.failed("w", 1, 1, "NOT_FOUND: no such book", true, 5).process(p));
    }

    @Test
    void processorsAreDeterministicSoTheBackupGetsTheSameValue() {
        Task start = Task.pending(TaskType.CRAWL, 1, "j", 0);
        TaskProcessors.Claim claim = new TaskProcessors.Claim("n", "w", 42, LEASE);
        Map.Entry<String, Task> primary = entry(start);
        Map.Entry<String, Task> backup = entry(start);
        claim.process(primary);
        claim.process(backup);
        assertEquals(primary.getValue().toMap(), backup.getValue().toMap());
        assertSame(Task.CLAIMED, backup.getValue().getState());
    }
}
