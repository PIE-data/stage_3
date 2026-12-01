package es.ulpgc.piedata.worker.http;

import com.hazelcast.cluster.ClusterState;
import com.hazelcast.core.HazelcastInstance;
import es.ulpgc.piedata.common.http.ServiceServer;
import es.ulpgc.piedata.common.json.Json;
import es.ulpgc.piedata.worker.WorkerConfig;
import es.ulpgc.piedata.worker.cluster.ClusterNode;
import es.ulpgc.piedata.worker.roles.RoleRunner;
import io.javalin.Javalin;
import org.slf4j.MDC;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Internal HTTP interface of a worker. Only the search routes added by the search role are meant
 * to be reached through the gateway; {@code /health/*}, {@code /status} and admin routes are for
 * Consul, scripts and operators (docs/ARCHITECTURE.md section 6).
 */
public final class WorkerHttp {

    public static final String REQUEST_ID = "X-Request-ID";
    public static final String SERVED_BY = "X-Served-By";
    public static final String MDC_REQUEST = "request_id";

    private WorkerHttp() {
    }

    public static Javalin create(WorkerConfig cfg, HazelcastInstance hz, Supplier<List<RoleRunner>> roles,
                                 Supplier<Map<String, Object>> taskLoops) {
        Javalin app = ServiceServer.create(cfg.raw(), c -> {}, () -> {
            Map<String, Object> m = status(cfg, hz, roles.get());
            m.put("task_loops", taskLoops.get());
            return m;
        });
        String servedBy = cfg.nodeId() + "/" + cfg.workerId();

        // Every request carries an id: the gateway's X-Request-ID, or a new one. It is returned to
        // the caller and written on every log line of the request (MDC), so a client error, a
        // gateway access-log line and a backend log line can be matched.
        app.before(ctx -> {
            String id = ctx.header(REQUEST_ID);
            if (id == null || id.isBlank()) {
                id = UUID.randomUUID().toString();
            }
            MDC.put(MDC_REQUEST, id);
            ctx.header(REQUEST_ID, id);
            ctx.header(SERVED_BY, servedBy);
        });
        app.after(ctx -> MDC.remove(MDC_REQUEST));

        // Liveness: the process answers. Consul uses it to tell "dead" from "not ready".
        app.get("/health/live", ctx -> ctx.result(Json.write(Map.of("status", "UP", "worker_id", cfg.workerId()))));

        // Readiness: this worker can serve the required state now (brief section 3.3).
        app.get("/health/ready", ctx -> {
            List<String> reasons = notReadyReasons(hz, roles.get());
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("status", reasons.isEmpty() ? "READY" : "NOT_READY");
            body.put("worker_id", cfg.workerId());
            body.put("reasons", reasons);
            ctx.status(reasons.isEmpty() ? 200 : 503).result(Json.write(body));
        });
        return app;
    }

    /** Empty when the member is in a working cluster and every role is ready. */
    public static List<String> notReadyReasons(HazelcastInstance hz, List<RoleRunner> roles) {
        List<String> reasons = new ArrayList<>();
        if (!hz.getLifecycleService().isRunning()) {
            reasons.add("hazelcast member not running");
            return reasons;
        }
        ClusterState state = hz.getCluster().getClusterState();
        if (state != ClusterState.ACTIVE) {
            reasons.add("cluster state " + state);
        }
        if (roles.isEmpty()) {
            reasons.add("roles not started");
        }
        for (RoleRunner r : roles) {
            r.notReadyReason().ifPresent(reason -> reasons.add(r.role().id() + ": " + reason));
        }
        return reasons;
    }

    static Map<String, Object> status(WorkerConfig cfg, HazelcastInstance hz, List<RoleRunner> roles) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("node_id", cfg.nodeId());
        m.put("worker_id", cfg.workerId());
        m.put("design", cfg.design().name());
        m.put("roles", cfg.rolesText());
        m.put("advertise", cfg.advertiseHost() + ":" + cfg.httpPort());
        // Wall clock of this machine, used by scripts/check-cluster.sh to estimate clock skew
        // between machines (fault timelines compare logs written by different clocks).
        m.put("time_ms", System.currentTimeMillis());
        Map<String, Object> roleStatus = new LinkedHashMap<>();
        for (RoleRunner r : roles) {
            roleStatus.put(r.role().id(), r.status());
        }
        m.put("role_status", roleStatus);
        Map<String, Object> cluster = new LinkedHashMap<>();
        if (hz.getLifecycleService().isRunning()) {
            cluster.put("name", cfg.clusterName());
            cluster.put("state", hz.getCluster().getClusterState().name());
            // True when no partition is migrating and every backup is in place: the healthy
            // baseline required before a fault test (brief section 5).
            cluster.put("safe", hz.getPartitionService().isClusterSafe());
            cluster.put("local_member", hz.getCluster().getLocalMember().getAddress().toString());
            cluster.put("members", ClusterNode.members(hz));
        } else {
            cluster.put("state", "NOT_RUNNING");
        }
        m.put("cluster", cluster);
        return m;
    }
}
