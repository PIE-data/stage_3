package es.ulpgc.piedata.worker;

import com.hazelcast.core.HazelcastInstance;
import es.ulpgc.piedata.worker.cluster.ClusterNode;
import es.ulpgc.piedata.worker.coord.Coordination;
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
    private Coordination coordination;
    private Javalin http;
    private ConsulRegistration registration;

    public Worker(WorkerConfig config) {
        this.config = config;
    }

    public synchronized Worker start() throws Exception {
        LOG.info("starting worker node={} worker={} roles={} design={}",
                config.nodeId(), config.workerId(), config.rolesText(), config.design());
        hazelcast = ClusterNode.start(config);
        coordination = Coordination.start(config, hazelcast);
        http = WorkerHttp.create(config, hazelcast, () -> List.copyOf(roles), coordination::status);
        coordination.registerRoutes(http);
        WorkerContext context = new WorkerContext(config, hazelcast, coordination, http);
        for (Role role : config.roles()) {
            RoleRunner runner = RoleFactory.create(role, config.design());
            runner.start(context);
            roles.add(runner);
        }
        http.start(config.bindHost(), config.httpPort());
        String agent = config.raw().get("consul.agent.url", "");
        if (!agent.isEmpty()) {
            registration = new ConsulRegistration(agent);
            registration.register(config, http.port());
        }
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

    public Coordination coordination() {
        return coordination;
    }

    public List<RoleRunner> roles() {
        return List.copyOf(roles);
    }

    @Override
    public synchronized void close() {
        LOG.info("stopping worker {}", config.workerId());
        if (registration != null) {
            quietly("Consul registration", registration::deregister);
            registration = null;
        }
        if (http != null) {
            quietly("http server", http::stop);
        }
        for (RoleRunner r : roles) {
            quietly("role " + r.role().id(), r::close);
        }
        roles.clear();
        if (coordination != null) {
            quietly("coordination", coordination::close);
        }
        if (hazelcast != null) {
            quietly("hazelcast", () -> {
                if (hazelcast.getLifecycleService().isRunning()) {
                    hazelcast.shutdown();
                }
            });
        }
        LOG.info("worker {} stopped", config.workerId());
    }

    /** Shutdown continues even if one part fails (e.g. the cluster member was already terminated). */
    private static void quietly(String what, Runnable step) {
        try {
            step.run();
        } catch (RuntimeException e) {
            LOG.warn("{} did not stop cleanly: {}", what, e.toString());
        }
    }
}
