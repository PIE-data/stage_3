package es.ulpgc.piedata.worker.designb;

import com.hazelcast.core.HazelcastInstance;
import es.ulpgc.piedata.common.http.BadRequestException;
import es.ulpgc.piedata.common.json.Json;
import es.ulpgc.piedata.search.SearchRequest;
import es.ulpgc.piedata.worker.WorkerContext;
import es.ulpgc.piedata.worker.roles.Role;
import es.ulpgc.piedata.worker.roles.RoleRunner;
import io.javalin.http.Context;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Search role of design B: {@code GET /search} with the Stage 2 parameters and response, computed
 * on the distributed index; internal routes show where the index lives (docs/INDEX.md §3).
 */
public final class DistributedSearchRole implements RoleRunner {

    private static final Logger LOG = LoggerFactory.getLogger(DistributedSearchRole.class);
    public static final String INDEX_VERSION_HEADER = "X-Index-Version";

    private volatile HazelcastInstance hz;
    private DistributedIndex index;
    private DistributedSearch search;
    private final AtomicLong queries = new AtomicLong();

    @Override
    public Role role() {
        return Role.SEARCH;
    }

    @Override
    public void start(WorkerContext ctx) {
        hz = ctx.hazelcast();
        index = new DistributedIndex(hz);
        DistributedSearch.Mode mode = DistributedSearch.Mode.valueOf(
                ctx.config().raw().get("search.b.mode").trim().toUpperCase(Locale.ROOT));
        search = new DistributedSearch(index, mode);

        ctx.http().get("/search", c -> {
            SearchRequest request = SearchRequest.parse(param(c, "q"), param(c, "author"), param(c, "language"),
                    param(c, "year"), param(c, "offset"), param(c, "limit"));
            long start = System.nanoTime();
            DistributedSearch.Result r = search.search(request);
            queries.incrementAndGet();
            LOG.info("search q='{}' -> {} result(s) of {} visible books, index version {}, term owners {} ({} ms)",
                    request.query(), r.response().total(), r.visibleBooks(), r.indexVersion(), r.termOwners(),
                    (System.nanoTime() - start) / 1_000_000);
            c.header(INDEX_VERSION_HEADER, String.valueOf(r.indexVersion()));
            c.contentType("application/json; charset=utf-8").result(Json.write(r.response()));
        });
        ctx.http().get("/internal/index/stats", c -> c.result(Json.write(index.stats())));
        ctx.http().get("/internal/index/partitions", c -> {
            Map<String, Object> body = new LinkedHashMap<>(index.placement());
            String term = c.queryParam("term");
            if (term != null && !term.isBlank()) {
                body.put("term", term);
                var owner = index.ownerOf(term);
                body.put("term_owner", owner == null ? "unassigned" : String.valueOf(owner.getAddress()));
            }
            c.result(Json.write(body));
        });
        ctx.http().get("/internal/index/export", c -> {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            index.exportCanonical(out);
            c.contentType("application/json; charset=utf-8").result(out.toByteArray());
        });
        LOG.info("design B search role started (tf computed on {})", mode == DistributedSearch.Mode.OWNERS
                ? "the members that own the terms" : "this worker after copying postings");
    }

    private static String param(Context ctx, String name) {
        if (ctx.queryParams(name).size() > 1) {
            throw new BadRequestException("invalid_parameter", name + " must be specified only once");
        }
        return ctx.queryParam(name);
    }

    /**
     * Ready as soon as this member's Hazelcast lifecycle is running (docs/INDEX.md §3.4).
     * Partition migration is intentionally not gated here: {@code isClusterSafe()} is cluster-wide,
     * so gating readiness on it marks every worker NOT_READY simultaneously when a member joins
     * and empties the gateway upstream; {@code IMap} reads retry atomically during migration and
     * migration state remains visible in {@code /status} ({@code cluster.safe}).
     */
    @Override
    public Optional<String> notReadyReason() {
        if (hz == null || !hz.getLifecycleService().isRunning()) {
            return Optional.of("not started");
        }
        return Optional.empty();
    }

    @Override
    public Map<String, Object> status() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("implemented", true);
        m.put("design", "B");
        m.put("queries", queries.get());
        if (index != null && hz.getLifecycleService().isRunning()) {
            m.put("index", index.stats());
        }
        return m;
    }

    @Override
    public void close() {
        // Routes stop with the HTTP server; nothing else to release.
    }
}
