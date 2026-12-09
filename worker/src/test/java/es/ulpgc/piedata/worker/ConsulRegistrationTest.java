package es.ulpgc.piedata.worker;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpServer;
import es.ulpgc.piedata.common.config.AppConfig;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.LinkedBlockingQueue;

import static org.junit.jupiter.api.Assertions.*;

class ConsulRegistrationTest {
    private record Call(String method, String path, String body) {}

    @Test
    void advertisesConfiguredRolesBothChecksAndTheActualPort() throws Exception {
        HttpServer agent = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var calls = new LinkedBlockingQueue<Call>();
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
                var service = new ConsulRegistration("http://127.0.0.1:" + agent.getAddress().getPort());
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
}
