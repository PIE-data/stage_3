package es.ulpgc.piedata.worker.coord;

import com.hazelcast.core.HazelcastInstanceNotActiveException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Task loop of one role: {@code threads} threads each claim a task of {@code type}, keep its lease
 * alive while the {@link TaskHandler} runs, then report the result (docs/COORDINATION.md §3).
 * Roles (#3, #4, #5) only write the handler.
 */
public final class TaskRunner implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(TaskRunner.class);

    private final TaskType type;
    private final int threads;
    private final TaskStore store;
    private final TaskHandler handler;
    private final AtomicBoolean running = new AtomicBoolean();
    private final AtomicInteger busy = new AtomicInteger();
    private final AtomicLong claimed = new AtomicLong();
    private final AtomicLong done = new AtomicLong();
    private final AtomicLong retried = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();
    private ExecutorService loops;
    private ScheduledExecutorService renewals;

    public TaskRunner(TaskType type, int threads, TaskStore store, TaskHandler handler) {
        if (threads <= 0) {
            throw new IllegalArgumentException("threads must be positive");
        }
        this.type = type;
        this.threads = threads;
        this.store = store;
        this.handler = handler;
    }

    public TaskRunner start() {
        if (!running.compareAndSet(false, true)) {
            return this;
        }
        AtomicInteger n = new AtomicInteger();
        loops = Executors.newFixedThreadPool(threads, r -> daemon(r, type.id() + "-task-" + n.incrementAndGet()));
        renewals = Executors.newSingleThreadScheduledExecutor(r -> daemon(r, type.id() + "-lease-renewal"));
        for (int i = 0; i < threads; i++) {
            loops.submit(this::loop);
        }
        LOG.info("{} task runner started with {} thread(s)", type.id(), threads);
        return this;
    }

    private void loop() {
        long idle = store.settings().idlePollMs();
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                Optional<Task> task = store.claim(type);
                if (task.isPresent()) {
                    run(task.get());
                } else {
                    Thread.sleep(idle);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (HazelcastInstanceNotActiveException e) {
                // The member of this worker is gone for good (crash, shutdown): nothing left to do.
                if (running.get()) {
                    LOG.error("{} task loop stops: the cluster member of this worker is no longer active", type.id());
                }
                return;
            } catch (RuntimeException e) {
                // Cluster temporarily unavailable (migration, network): wait and try again.
                if (running.get()) {
                    LOG.warn("{} task loop error: {}", type.id(), e.toString());
                    sleepQuietly(idle);
                }
            }
        }
    }

    private void run(Task task) {
        claimed.incrementAndGet();
        busy.incrementAndGet();
        MDC.put(TaskStore.MDC_TASK, task.getTaskId());
        long renewMs = store.settings().renewMs();
        ScheduledFuture<?> renewal = renewals.scheduleAtFixedRate(() -> renew(task), renewMs, renewMs, TimeUnit.MILLISECONDS);
        long start = System.nanoTime();
        try {
            handler.handle(task);
            report(task, store.complete(task), null, start);
        } catch (PermanentTaskException e) {
            report(task, store.fail(task, e.code() + ": " + e.getMessage(), true), e.code() + ": " + e.getMessage(), start);
        } catch (InterruptedException e) {
            // Worker stopping: give the task back at once instead of waiting for the lease.
            // The interrupt flag is restored after the report (a remote call must not see it).
            try {
                report(task, store.fail(task, "worker stopping", false), "worker stopping", start);
            } finally {
                Thread.currentThread().interrupt();
            }
        } catch (Exception e) {
            report(task, store.fail(task, e.toString(), false), e.toString(), start);
        } finally {
            renewal.cancel(false);
            busy.decrementAndGet();
            MDC.remove(TaskStore.MDC_TASK);
        }
    }

    private void renew(Task task) {
        try {
            if (!store.renew(task)) {
                LOG.warn("lease of {} attempt {} lost: another worker may run it", task.getTaskId(), task.getAttempt());
            }
        } catch (HazelcastInstanceNotActiveException e) {
            LOG.debug("lease of {} not renewed: cluster member no longer active", task.getTaskId());
        } catch (RuntimeException e) {
            LOG.warn("lease renewal of {} failed: {}", task.getTaskId(), e.toString());
        }
    }

    private void report(Task task, TaskProcessors.Outcome outcome, String error, long startNanos) {
        long ms = (System.nanoTime() - startNanos) / 1_000_000;
        switch (outcome) {
            case DONE -> {
                done.incrementAndGet();
                LOG.info("completed {} attempt {} in {} ms", task.getTaskId(), task.getAttempt(), ms);
            }
            case RETRY -> {
                retried.incrementAndGet();
                LOG.warn("failed {} attempt {} after {} ms, will be retried: {}", task.getTaskId(), task.getAttempt(), ms, error);
            }
            case FAILED -> {
                failed.incrementAndGet();
                LOG.error("failed {} permanently at attempt {}: {}", task.getTaskId(), task.getAttempt(), error);
            }
            case REJECTED -> {
                rejected.incrementAndGet();
                LOG.warn("result of {} attempt {} rejected: the lease had expired and the task was re-claimed",
                        task.getTaskId(), task.getAttempt());
            }
        }
    }

    public Map<String, Object> status() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("type", type.id());
        m.put("threads", threads);
        m.put("running", running.get());
        m.put("busy", busy.get());
        m.put("claimed", claimed.get());
        m.put("done", done.get());
        m.put("retried", retried.get());
        m.put("failed", failed.get());
        m.put("rejected", rejected.get());
        return m;
    }

    @Override
    public void close() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        loops.shutdownNow();   // interrupts handlers: their tasks are given back (see run)
        try {
            if (!loops.awaitTermination(10, TimeUnit.SECONDS)) {
                LOG.warn("{} task threads still running after 10 s", type.id());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        renewals.shutdownNow();
        LOG.info("{} task runner stopped: {}", type.id(), status());
    }

    private static Thread daemon(Runnable r, String name) {
        Thread t = new Thread(r, name);
        t.setDaemon(true);
        return t;
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
