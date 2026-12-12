package es.ulpgc.piedata.worker;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import es.ulpgc.piedata.common.config.AppConfig;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class ConsulRegistrationTest {
    private record Call(String method, String path, String body) {}

    @Test
    void advertisesConfiguredRolesBothChecksAndTheActualPort() throws Exception {
        HttpServer agent = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var calls = new LinkedBlockingQueue<Call>();
        agent.createContext("/v1/status/leader", exchange -> respond(exchange, 200, "\"127.0.0.1:8300\""));
        agent.createContext("/", exchange -> {
            calls.add(new Call(exchange.getRequestMethod(), exchange.getRequestURI().toString(),
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        agent.start();
        try {
            String previousServiceId = null;
            String previousWorkerId = null;
            for (String roles : List.of("crawl,index", "search")) {
                var env = Map.of("WORKER_ROLES", roles, "ADVERTISE_HOST", "127.0.0.1", "SERVER_PORT", "0");
                var cfg = WorkerConfig.from(AppConfig.load(WorkerConfig.DEFAULTS, env, new Properties()));
                var service = new ConsulRegistration(agentUrl(agent));
                service.register(cfg, 7111);
                Call call = calls.remove();
                assertEquals("PUT", call.method());
                assertEquals("/v1/agent/service/register?replace-existing-checks=true", call.path());
                JsonObject json = JsonParser.parseString(call.body()).getAsJsonObject();
                var tags = new ArrayList<String>();
                json.getAsJsonArray("Tags").forEach(tag -> tags.add(tag.getAsString()));
                assertEquals(List.of(roles.split(",")), tags);
                assertEquals(7111, json.get("Port").getAsInt());
                var checks = json.getAsJsonArray("Checks");
                assertEquals(2, checks.size());
                assertEquals("http://127.0.0.1:7111/health/live", checks.get(0).getAsJsonObject().get("HTTP").getAsString());
                assertEquals("http://127.0.0.1:7111/health/ready", checks.get(1).getAsJsonObject().get("HTTP").getAsString());
                String currentId = json.get("ID").getAsString();
                if (previousServiceId != null) {
                    assertEquals(previousServiceId, currentId, "restart on the same endpoint replaces the service");
                    assertNotEquals(previousWorkerId, cfg.workerId(), "worker identity changes independently");
                }
                previousServiceId = currentId;
                previousWorkerId = cfg.workerId();
                service.deregister();
                assertEquals("/v1/agent/service/deregister/" + json.get("ID").getAsString(), calls.remove().path());
            }
        } finally {
            agent.stop(0);
        }
    }

    @Test
    void waitsForLeaderAndRetriesFailedRegistrationWithTheSamePayload() throws Exception {
        HttpServer agent = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var leaderRequests = new AtomicInteger();
        var registrations = new LinkedBlockingQueue<Call>();
        agent.createContext("/v1/status/leader", exchange -> {
            boolean elected = leaderRequests.incrementAndGet() > 2;
            respond(exchange, 200, elected ? "\"127.0.0.1:8300\"" : "\"\"");
        });
        agent.createContext("/v1/agent/service/register", exchange -> {
            int status = registrations.isEmpty() ? 503 : 200;
            if (leaderRequests.get() <= 2) {
                status = 400;
            }
            registrations.add(new Call(exchange.getRequestMethod(), exchange.getRequestURI().toString(),
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
            respond(exchange, status, "");
        });
        agent.start();
        try {
            var service = new ConsulRegistration(agentUrl(agent));
            service.register(configWithTimeout(10), 7111);
            assertEquals(2, registrations.size());
            assertEquals(registrations.remove(), registrations.remove());
            assertTrue(leaderRequests.get() >= 3);
        } finally {
            agent.stop(0);
        }
    }

    @Test
    void stopsWaitingWhenTheLeaderDoesNotAppearBeforeTheDeadline() throws Exception {
        HttpServer agent = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var leaderRequests = new AtomicInteger();
        var registrations = new AtomicInteger();
        agent.createContext("/v1/status/leader", exchange -> {
            leaderRequests.incrementAndGet();
            respond(exchange, 200, "\"\"");
        });
        agent.createContext("/v1/agent/service/register", exchange -> {
            registrations.incrementAndGet();
            respond(exchange, 200, "");
        });
        agent.start();
        try {
            var service = new ConsulRegistration(agentUrl(agent));
            var failure = assertTimeoutPreemptively(Duration.ofSeconds(4),
                    () -> assertThrows(IllegalStateException.class, () -> service.register(configWithTimeout(1), 7111)));
            assertTrue(failure.getMessage().contains("timed out after 1 s"));
            assertTrue(leaderRequests.get() >= 2);
            assertEquals(0, registrations.get());
        } finally {
            agent.stop(0);
        }
    }

    @Test
    void boundsAStalledRegistrationRequestByTheOverallDeadline() throws Exception {
        HttpServer agent = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var release = new CountDownLatch(1);
        var registrations = new AtomicInteger();
        agent.createContext("/v1/status/leader", exchange -> respond(exchange, 200, "\"127.0.0.1:8300\""));
        agent.createContext("/v1/agent/service/register", exchange -> {
            registrations.incrementAndGet();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        agent.start();
        try {
            var service = new ConsulRegistration(agentUrl(agent));
            var failure = assertTimeoutPreemptively(Duration.ofSeconds(4),
                    () -> assertThrows(IllegalStateException.class, () -> service.register(configWithTimeout(1), 7111)));
            assertTrue(failure.getMessage().contains("timed out after 1 s"));
            assertEquals(1, registrations.get());
        } finally {
            release.countDown();
            agent.stop(0);
        }
    }

    @Test
    void failsImmediatelyWhenConsulRejectsRegistration() throws Exception {
        HttpServer agent = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var registrations = new AtomicInteger();
        agent.createContext("/v1/status/leader", exchange -> respond(exchange, 200, "\"127.0.0.1:8300\""));
        agent.createContext("/v1/agent/service/register", exchange -> {
            registrations.incrementAndGet();
            respond(exchange, 403, "");
        });
        agent.start();
        try {
            var service = new ConsulRegistration(agentUrl(agent));
            var failure = assertTimeoutPreemptively(Duration.ofSeconds(4),
                    () -> assertThrows(IllegalStateException.class, () -> service.register(configWithTimeout(30), 7111)));
            assertTrue(failure.getMessage().contains("returned HTTP 403"));
            assertEquals(1, registrations.get());
        } finally {
            agent.stop(0);
        }
    }

    private static WorkerConfig configWithTimeout(int seconds) {
        var env = Map.of("ADVERTISE_HOST", "127.0.0.1", "CONSUL_REGISTRATION_TIMEOUT_S", Integer.toString(seconds));
        return WorkerConfig.from(AppConfig.load(WorkerConfig.DEFAULTS, env, new Properties()));
    }

    private static String agentUrl(HttpServer agent) {
        return "http://127.0.0.1:" + agent.getAddress().getPort();
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        try (exchange) {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
            if (bytes.length > 0) {
                exchange.getResponseBody().write(bytes);
            }
        }
    }
}
