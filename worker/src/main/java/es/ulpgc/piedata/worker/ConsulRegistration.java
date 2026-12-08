package es.ulpgc.piedata.worker;

import es.ulpgc.piedata.common.json.Json;
import es.ulpgc.piedata.worker.roles.Role;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Registers one running worker with its local Consul agent. */
final class ConsulRegistration {
    private String serviceId;
    private final URI agent;
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();

    ConsulRegistration(String agentUrl) {
        agent = URI.create(agentUrl);
    }

    void register(WorkerConfig config, int port) throws URISyntaxException {
        URI base = new URI("http", null, config.advertiseHost(), port, null, null, null);
        // Replacing a process on the same endpoint replaces its stale Consul registration.
        // Process identity still comes from worker_id in metadata and response headers.
        serviceId = "worker-" + UUID.nameUUIDFromBytes(base.toString().getBytes(StandardCharsets.UTF_8));
        Map<String, String> live = Map.of("CheckID", serviceId + "-live", "Name", "Worker liveness",
                "HTTP", base.resolve("/health/live").toString(), "Interval", "2s", "Timeout", "1s",
                "DeregisterCriticalServiceAfter", "2m");
        Map<String, String> ready = Map.of("CheckID", serviceId + "-ready", "Name", "Worker readiness",
                "HTTP", base.resolve("/health/ready").toString(), "Interval", "2s", "Timeout", "1s");
        String payload = Json.write(Map.of("ID", serviceId, "Name", "pie-worker",
                "Address", config.advertiseHost(), "Port", port,
                "Tags", config.roles().stream().map(Role::id).toList(),
                "Meta", Map.of("node_id", config.nodeId(), "worker_id", config.workerId(),
                        "design", config.design().name()), "Checks", List.of(live, ready)));
        put("/v1/agent/service/register?replace-existing-checks=true", HttpRequest.BodyPublishers.ofString(payload));
    }

    void deregister() {
        if (serviceId != null) {
            put("/v1/agent/service/deregister/" + serviceId, HttpRequest.BodyPublishers.noBody());
        }
    }

    private void put(String path, HttpRequest.BodyPublisher body) {
        HttpRequest request = HttpRequest.newBuilder(agent.resolve(path)).timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json").PUT(body).build();
        try {
            int status = client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
            if (status / 100 != 2) {
                throw new IllegalStateException("Consul PUT " + path + " returned HTTP " + status);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Consul PUT " + path + " failed", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Consul registration request interrupted", e);
        }
    }
}
