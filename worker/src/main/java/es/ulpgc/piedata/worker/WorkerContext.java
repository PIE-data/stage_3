package es.ulpgc.piedata.worker;

import com.hazelcast.core.HazelcastInstance;
import io.javalin.Javalin;

/**
 * What a role receives at start-up: the configuration, the Hazelcast member of this worker
 * (shared state, coordination, design B index) and the HTTP server to add internal routes to.
 */
public record WorkerContext(WorkerConfig config, HazelcastInstance hazelcast, Javalin http) {
}
