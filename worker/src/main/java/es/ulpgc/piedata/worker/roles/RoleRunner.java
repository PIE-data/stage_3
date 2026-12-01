package es.ulpgc.piedata.worker.roles;

import es.ulpgc.piedata.worker.WorkerContext;

import java.util.Map;
import java.util.Optional;

/**
 * One role running inside a worker. Issues #3 (crawl), #4 (design A index/search) and #5
 * (design B index/search) replace the placeholders through {@link RoleFactory}; nothing else in
 * the worker changes.
 *
 * <p>Life cycle: {@link #start} once, after the Hazelcast member and the HTTP server exist but
 * before the server accepts requests; {@link #close} once at shutdown.
 */
public interface RoleRunner extends AutoCloseable {

    Role role();

    /** Starts background work (task loops, sync threads) and registers internal HTTP routes. */
    void start(WorkerContext context) throws Exception;

    /**
     * Empty when this role can serve the required state; otherwise the reason, which is shown
     * by {@code /health/ready} (e.g. "local index version 41 &lt; published 43").
     */
    Optional<String> notReadyReason();

    /** Role-specific fields for {@code GET /status}. */
    Map<String, Object> status();

    @Override
    void close();
}
