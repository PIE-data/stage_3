package es.ulpgc.piedata.worker;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import es.ulpgc.piedata.common.config.AppConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Local mode in one JVM: three workers with different roles, found through the TCP-IP member
 * list on 127.0.0.1, form one Hazelcast cluster and report it on their HTTP interfaces.
 */
class WorkerClusterTest {

    private static final HttpClient CLIENT = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final List<Worker> workers = new ArrayList<>();

    @AfterEach
    void stopAll() {
        workers.forEach(Worker::close);
    }

    private Worker start(String workerId, String roles) throws Exception {
        Map<String, String> env = new HashMap<>();
        env.put("WORKER_ROLES", roles);
        env.put("NODE_ID", "test-node");
        env.put("WORKER_ID", workerId);
        env.put("SERVER_PORT", "0");
        env.put("SERVER_BIND", "127.0.0.1");
        env.put("ADVERTISE_HOST", "127.0.0.1");
        env.put("HZ_CLUSTER_NAME", "worker-cluster-test-" + ProcessHandle.current().pid());
        env.put("HZ_PORT", "5901");
        env.put("HZ_MEMBERS", "127.0.0.1");   // host only: Hazelcast tries hz.port .. hz.port + hz.port.count - 1
        env.put("HZ_JOIN_WAIT_S", "1");
        WorkerConfig cfg = WorkerConfig.from(AppConfig.load(WorkerConfig.DEFAULTS, env, new Properties()));
        Worker w = new Worker(cfg).start();
        workers.add(w);
        return w;
    }

    private static HttpResponse<String> get(Worker w, String path, String requestId) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + w.httpPort() + path));
        if (requestId != null) {
            b.header("X-Request-ID", requestId);
        }
        return CLIENT.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void threeWorkersWithDifferentRolesFormOneCluster() throws Exception {
        Worker a = start("w-crawl", "crawl");
        Worker b = start("w-index", "index");
        Worker c = start("w-search", "search,crawl");

        for (Worker w : List.of(a, b, c)) {
            assertEquals(3, w.hazelcast().getCluster().getMembers().size());
        }

        HttpResponse<String> status = get(c, "/status", "req-42");
        assertEquals(200, status.statusCode());
        assertEquals("req-42", status.headers().firstValue("X-Request-ID").orElseThrow());
        assertEquals("test-node/w-search", status.headers().firstValue("X-Served-By").orElseThrow());

        JsonObject body = JsonParser.parseString(status.body()).getAsJsonObject();
        assertEquals("crawl,search", body.get("roles").getAsString());
        JsonArray members = body.getAsJsonObject("cluster").getAsJsonArray("members");
        Set<String> seen = new TreeSet<>();
        members.forEach(m -> seen.add(m.getAsJsonObject().get("worker_id").getAsString()
                + "=" + m.getAsJsonObject().get("roles").getAsString()));
        assertEquals(Set.of("w-crawl=crawl", "w-index=index", "w-search=crawl,search"), seen);

        HttpResponse<String> ready = get(a, "/health/ready", null);
        assertEquals(200, ready.statusCode(), ready.body());
        assertTrue(ready.headers().firstValue("X-Request-ID").isPresent(), "an id is generated when missing");
        assertEquals(200, get(b, "/health/live", null).statusCode());

        // A worker that stops leaves the cluster; the others keep working.
        b.close();
        workers.remove(b);
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (a.hazelcast().getCluster().getMembers().size() != 2 && System.nanoTime() < deadline) {
            Thread.sleep(100);
        }
        assertEquals(2, a.hazelcast().getCluster().getMembers().size());
        assertEquals(200, get(a, "/health/ready", null).statusCode());
    }
}
