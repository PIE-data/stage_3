package es.ulpgc.piedata.worker.coord;

import es.ulpgc.piedata.common.config.AppConfig;
import es.ulpgc.piedata.common.config.ConfigException;

/** Timing and retry settings of the task layer ({@code task.*} keys of worker.properties). */
public record TaskSettings(
        long leaseMs,
        long renewMs,
        int maxAttempts,
        long reaperIntervalMs,
        long idlePollMs,
        int claimBatch
) {

    public static TaskSettings from(AppConfig c) {
        TaskSettings s = new TaskSettings(
                c.getInt("task.lease.ms"),
                c.getInt("task.renew.ms"),
                c.getInt("task.max.attempts"),
                c.getInt("task.reaper.interval.ms"),
                c.getInt("task.idle.poll.ms"),
                c.getInt("task.claim.batch"));
        if (s.leaseMs <= 0 || s.renewMs <= 0 || s.maxAttempts <= 0 || s.reaperIntervalMs <= 0
                || s.idlePollMs <= 0 || s.claimBatch <= 0) {
            throw new ConfigException("task.* settings must be positive: " + s);
        }
        if (s.renewMs >= s.leaseMs) {
            throw new ConfigException("task.renew.ms (" + s.renewMs + ") must be shorter than task.lease.ms ("
                    + s.leaseMs + "), otherwise a busy worker loses its lease");
        }
        return s;
    }
}
