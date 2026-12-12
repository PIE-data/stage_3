package es.ulpgc.piedata.worker;

import es.ulpgc.piedata.common.json.Json;
import es.ulpgc.piedata.worker.roles.Role;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Registers one running worker with its local Consul agent. */
final class ConsulRegistration {
    private static final Logger LOG = LoggerFactory.getLogger(ConsulRegistration.class);
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(5);
    private static final long INITIAL_BACKOFF_NANOS = TimeUnit.MILLISECONDS.toNanos(250);
    private static final long MAX_BACKOFF_NANOS = TimeUnit.SECONDS.toNanos(5);
    private static final String LEADER_PATH = "/v1/status/leader";
    private static final String REGISTER_PATH = "/v1/agent/service/register?replace-existing-checks=true";

    private String serviceId;
    private final URI agent;
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();

    ConsulRegistration(String agentUrl) {
        agent = URI.create(agentUrl);
    }

    void register(WorkerConfig config, int port) throws URISyntaxException, InterruptedException {
        URI base = new URI("http", null, config.advertiseHost(), port, null, null, null);
        // Replacing a process on the same endpoint replaces its stale Consul registration.
        // Process identity still comes from worker_id in metadata and response headers.
        String id = "worker-" + UUID.nameUUIDFromBytes(base.toString().getBytes(StandardCharsets.UTF_8));
        Map<String, String> live = Map.of("CheckID", id + "-live", "Name", "Worker liveness",
                "HTTP", base.resolve("/health/live").toString(), "Interval", "2s", "Timeout", "1s",
                "DeregisterCriticalServiceAfter", "2m");
        Map<String, String> ready = Map.of("CheckID", id + "-ready", "Name", "Worker readiness",
                "HTTP", base.resolve("/health/ready").toString(), "Interval", "2s", "Timeout", "1s");
        String payload = Json.write(Map.of("ID", id, "Name", "pie-worker",
                "Address", config.advertiseHost(), "Port", port,
                "Tags", config.roles().stream().map(Role::id).toList(),
                "Meta", Map.of("node_id", config.nodeId(), "worker_id", config.workerId(),
                        "design", config.design().name()), "Checks", List.of(live, ready)));
        int timeoutSeconds = config.consulRegistrationTimeoutSeconds();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        long backoff = INITIAL_BACKOFF_NANOS;
        IOException lastFailure = null;
        for (int attempt = 1; deadline - System.nanoTime() > 0; attempt++) {
            try {
                requireLeader(deadline);
                Duration timeout = remainingRequestTimeout(deadline);
                // A timed-out PUT may already have registered the service. Keep its ID for cleanup.
                serviceId = id;
                put(REGISTER_PATH, HttpRequest.BodyPublishers.ofString(payload), timeout);
                LOG.info("Registered Consul service {} after {} attempt(s)", id, attempt);
                return;
            } catch (IOException e) {
                lastFailure = e;
                long delay = Math.min(backoff, deadline - System.nanoTime());
                if (delay > 0) {
                    LOG.warn("Consul registration attempt {} failed: {}; retrying in {} ms",
                            attempt, e.getMessage(), TimeUnit.NANOSECONDS.toMillis(delay));
                    TimeUnit.NANOSECONDS.sleep(delay);
                    backoff = Math.min(backoff * 2, MAX_BACKOFF_NANOS);
                }
            }
        }
        throw new IllegalStateException("Consul registration timed out after " + timeoutSeconds
                + " s: " + (lastFailure == null ? "deadline reached" : lastFailure.getMessage()), lastFailure);
    }

    private void requireLeader(long deadline) throws IOException, InterruptedException {
        HttpRequest request = request(LEADER_PATH, remainingRequestTimeout(deadline)).GET().build();
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        checkStatus("GET", LEADER_PATH, response.statusCode());
        String leader = Json.read(response.body(), String.class);
        if (leader == null || leader.isBlank()) {
            throw new IOException("Consul has no Raft leader");
        }
    }

    private static Duration remainingRequestTimeout(long deadline) throws IOException {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
            throw new IOException("Consul registration deadline reached");
        }
        return Duration.ofNanos(Math.min(remaining, REQUEST_TIMEOUT.toNanos()));
    }

    void deregister() {
        if (serviceId != null) {
            String path = "/v1/agent/service/deregister/" + serviceId;
            try {
                put(path, HttpRequest.BodyPublishers.noBody(), REQUEST_TIMEOUT);
            } catch (IOException e) {
                throw new UncheckedIOException("Consul PUT " + path + " failed", e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Consul deregistration request interrupted", e);
            }
        }
    }

    private HttpRequest.Builder request(String path, Duration timeout) {
        return HttpRequest.newBuilder(agent.resolve(path)).timeout(timeout);
    }

    private void put(String path, HttpRequest.BodyPublisher body, Duration timeout)
            throws IOException, InterruptedException {
        HttpRequest request = request(path, timeout)
                .header("Content-Type", "application/json").PUT(body).build();
        checkStatus("PUT", path, client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode());
    }

    private static void checkStatus(String method, String path, int status) throws IOException {
        if (status / 100 == 2) {
            return;
        }
        String message = "Consul " + method + " " + path + " returned HTTP " + status;
        if (status / 100 == 5) {
            throw new IOException(message);
        }
        throw new IllegalStateException(message);
    }
}
