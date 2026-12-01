package es.ulpgc.piedata.worker.coord;

/**
 * The work of one role for one task (#3 crawl, #4/#5 index). Must be idempotent: the same task can
 * run again after a crash or a lease expiry (docs/COORDINATION.md §1).
 *
 * <p>Return normally on success. Throw {@link PermanentTaskException} when retrying cannot help
 * (book not on the source, markers missing); any other exception is retried.
 */
@FunctionalInterface
public interface TaskHandler {
    void handle(Task task) throws Exception;
}
