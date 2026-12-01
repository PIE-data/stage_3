package es.ulpgc.piedata.worker;

import com.hazelcast.core.HazelcastInstance;
import es.ulpgc.piedata.worker.coord.Coordination;
import io.javalin.Javalin;

/**
 * What a role receives at start-up: the configuration, the Hazelcast member of this worker
 * (shared state, design B index), the coordination layer (tasks, documents, task loops; see
 * docs/COORDINATION.md) and the HTTP server to add internal routes to.
 */
public record WorkerContext(WorkerConfig config, HazelcastInstance hazelcast, Coordination coordination, Javalin http) {
}
