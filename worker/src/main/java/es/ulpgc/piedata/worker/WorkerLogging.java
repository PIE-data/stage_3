package es.ulpgc.piedata.worker;

import org.slf4j.ILoggerFactory;
import org.slf4j.LoggerFactory;

/**
 * Puts the identity of this worker into every log line. Logback context properties are written
 * by the JSON encoder on each line of every thread (HTTP, Hazelcast, role loops), unlike the MDC,
 * which belongs to one thread and is used only for {@code task_id} and {@code request_id}.
 */
public final class WorkerLogging {

    public static final String MDC_TASK = "task_id";

    private WorkerLogging() {
    }

    public static void identify(WorkerConfig cfg) {
        ILoggerFactory factory = LoggerFactory.getILoggerFactory();
        if (factory instanceof ch.qos.logback.classic.LoggerContext ctx) {
            ctx.putProperty("node_id", cfg.nodeId());
            ctx.putProperty("worker_id", cfg.workerId());
            ctx.putProperty("design", cfg.design().name());
            ctx.putProperty("roles", cfg.rolesText());
        }
    }
}
