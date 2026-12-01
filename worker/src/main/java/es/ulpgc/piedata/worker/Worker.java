package es.ulpgc.piedata.worker;

import com.hazelcast.core.HazelcastInstance;
import es.ulpgc.piedata.worker.cluster.ClusterNode;
import es.ulpgc.piedata.worker.http.WorkerHttp;
import es.ulpgc.piedata.worker.roles.Role;
import es.ulpgc.piedata.worker.roles.RoleFactory;
import es.ulpgc.piedata.worker.roles.RoleRunner;
import io.javalin.Javalin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * One worker process: a Hazelcast member, an HTTP server and the configured roles.
 * Start order: cluster member, HTTP routes, roles, then the server accepts requests. Stop order is
 * the reverse, so Consul sees the worker leave before its data moves to other members.
 */
public final class Worker implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(Worker.class);

    private final WorkerConfig config;
    private final List<RoleRunner> roles = new CopyOnWriteArrayList<>();
    private HazelcastInstance hazelcast;
    private Javalin http;

    public Worker(WorkerConfig config) {
        this.config = config;
    }

    public Worker start() throws Exception {
        LOG.info("starting worker node={} worker={} roles={} design={}",
                config.nodeId(), config.workerId(), config.rolesText(), config.design());
        hazelcast = ClusterNode.start(config);
        http = WorkerHttp.create(config, hazelcast, () -> List.copyOf(roles));
        WorkerContext context = new WorkerContext(config, hazelcast, http);
        for (Role role : config.roles()) {
            RoleRunner runner = RoleFactory.create(role, config.design());
            runner.start(context);
            roles.add(runner);
        }
        http.start(config.bindHost(), config.httpPort());
        LOG.info("worker ready to accept requests on {}:{} (advertised {}:{})",
                config.bindHost(), http.port(), config.advertiseHost(), http.port());
        return this;
    }

    public int httpPort() {
        return http.port();
    }

    public HazelcastInstance hazelcast() {
        return hazelcast;
    }

    public List<RoleRunner> roles() {
        return List.copyOf(roles);
    }

    @Override
    public void close() {
        LOG.info("stopping worker {}", config.workerId());
        if (http != null) {
            http.stop();
        }
        for (RoleRunner r : roles) {
            try {
                r.close();
            } catch (RuntimeException e) {
                LOG.warn("role {} did not stop cleanly", r.role().id(), e);
            }
        }
        roles.clear();
        if (hazelcast != null) {
            hazelcast.shutdown();
        }
        LOG.info("worker {} stopped", config.workerId());
    }
}
