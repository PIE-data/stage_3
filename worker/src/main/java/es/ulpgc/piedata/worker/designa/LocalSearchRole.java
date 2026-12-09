package es.ulpgc.piedata.worker.designa;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import es.ulpgc.piedata.common.config.AppConfig;
import es.ulpgc.piedata.common.config.ConfigException;
import es.ulpgc.piedata.common.datamart.Datamart;
import es.ulpgc.piedata.common.http.ApiException;
import es.ulpgc.piedata.common.http.BadRequestException;
import es.ulpgc.piedata.common.json.Json;
import es.ulpgc.piedata.search.SearchCatalog;
import es.ulpgc.piedata.search.SearchRequest;
import es.ulpgc.piedata.worker.WorkerConfig;
import es.ulpgc.piedata.worker.WorkerContext;
import es.ulpgc.piedata.worker.roles.Role;
import es.ulpgc.piedata.worker.roles.RoleRunner;
import io.javalin.Javalin;
import io.javalin.http.Context;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public final class LocalSearchRole implements RoleRunner {

    private static final Logger LOG = LoggerFactory.getLogger(LocalSearchRole.class);

    public static final String INDEX_VERSION_HEADER = "X-Index-Version";
    public static final String SNAPSHOT_ROUTE = "/internal/index/snapshot";
    public static final String STATS_ROUTE = "/internal/index/stats";
    public static final String EXPORT_ROUTE = "/internal/index/export";

    public static final String KEY_MAX_LAG = "index.max.lag";
    public static final String KEY_SYNC_INTERVAL_MS = "index.a.sync.ms";
    public static final String KEY_CACHE_MB = "index.a.cache.mb";
    public static final String KEY_SNAPSHOT_TIMEOUT_MS = "index.a.snapshot.timeout.ms";

    private static final int DEFAULT_MAX_LAG = 1;
    private static final int DEFAULT_SYNC_INTERVAL_MS = 200;
    private static final int DEFAULT_CACHE_MB = 64;
    private static final int DEFAULT_SNAPSHOT_TIMEOUT_MS = 30_000;

    private final AtomicBoolean running = new AtomicBoolean();
    private final AtomicBoolean bootstrapping = new AtomicBoolean();
    private final AtomicLong queriesServed = new AtomicLong();
    private final Semaphore syncWakeup = new Semaphore(1);

    private volatile HazelcastInstance hazelcast;
    private volatile Javalin httpServer;
    private volatile WorkerConfig workerConfig;
    private volatile DesignACoordinator coordinator;
    private volatile LocalDatamartStore store;
    private volatile HttpClient snapshotClient;
    private volatile UUID publishedListenerId;
    private volatile Thread syncThread;
    private volatile String lastReportedEndpoint;
    private volatile int maxLag;
    private volatile int syncIntervalMs;
    private volatile int snapshotTimeoutMs;

    @Override
    public Role role() {
        return Role.SEARCH;
    }

    @Override
    public void start(WorkerContext context) throws Exception {
        Objects.requireNonNull(context, "context must not be null");
        this.workerConfig = context.config();
        this.hazelcast = context.hazelcast();
        this.httpServer = context.http();
        AppConfig raw = workerConfig.raw();

        this.maxLag = validateNonNegative(KEY_MAX_LAG, raw.getInt(KEY_MAX_LAG, DEFAULT_MAX_LAG));
        this.syncIntervalMs = validatePositive(KEY_SYNC_INTERVAL_MS, raw.getInt(KEY_SYNC_INTERVAL_MS, DEFAULT_SYNC_INTERVAL_MS));
        int cacheMb = validatePositive(KEY_CACHE_MB, raw.getInt(KEY_CACHE_MB, DEFAULT_CACHE_MB));
        this.snapshotTimeoutMs = validatePositive(
                KEY_SNAPSHOT_TIMEOUT_MS,
                raw.getInt(KEY_SNAPSHOT_TIMEOUT_MS, DEFAULT_SNAPSHOT_TIMEOUT_MS));

        this.store = LocalDatamartStore.open(workerConfig.dataDir(), cacheMb);
        this.coordinator = new DesignACoordinator(hazelcast);
        this.snapshotClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(Math.min(10_000, snapshotTimeoutMs)))
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();

        registerRoutes(httpServer);

        running.set(true);
        this.publishedListenerId = coordinator.addPublishedListener(syncWakeup::release);
        reportCurrentWorkerState();

        this.syncThread = new Thread(this::runSyncLoop, "search-a-sync-" + workerConfig.workerId());
        this.syncThread.setDaemon(true);
        this.syncThread.start();

        LOG.info("design A search role started (localVersion={}, maxLag={}, syncMs={}, db={})",
                store.localVersion(), maxLag, syncIntervalMs, store.datamartFile());
    }

    @Override
    public Optional<String> notReadyReason() {
        if (!running.get() || store == null || coordinator == null) {
            return Optional.of("design A search role not started");
        }
        if (hazelcast == null || !hazelcast.getLifecycleService().isRunning()) {
            return Optional.of("hazelcast member not running");
        }
        if (bootstrapping.get()) {
            return Optional.of("bootstrapping index snapshot from peer");
        }
        long published = coordinator.publishedVersion();
        long local = store.localVersion();
        if (published == 0L) {
            return Optional.empty();
        }
        if (local <= 0L) {
            return Optional.of("local index version 0 < published " + published);
        }
        long minimumAllowed = Math.max(1L, published - maxLag);
        if (local < minimumAllowed) {
            return Optional.of("local index version " + local + " < required " + minimumAllowed
                    + " (published " + published + ", max lag " + maxLag + ")");
        }
        return Optional.empty();
    }

    @Override
    public Map<String, Object> status() {
        Map<String, Object> state = new LinkedHashMap<>();
        state.put("implemented", true);
        state.put("design", "A");
        state.put("queries", queriesServed.get());
        state.put("bootstrapping", bootstrapping.get());
        if (store != null && coordinator != null && hazelcast != null && hazelcast.getLifecycleService().isRunning()) {
            long published = coordinator.publishedVersion();
            state.put("index", store.localMetrics(published, maxLag));
        }
        return state;
    }

    @Override
    public void close() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        if (coordinator != null) {
            try {
                coordinator.removePublishedListener(publishedListenerId);
                if (hazelcast != null && hazelcast.getLifecycleService().isRunning()) {
                    coordinator.removeWorkerState(workerConfig.workerId());
                }
            } catch (RuntimeException ignored) {
            }
        }
        syncWakeup.release();
        Thread activeThread = this.syncThread;
        if (activeThread != null) {
            activeThread.interrupt();
            try {
                activeThread.join(5_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        LocalDatamartStore activeStore = this.store;
        if (activeStore != null) {
            activeStore.close();
        }
        LOG.info("design A search role stopped (queries={})", queriesServed.get());
    }

    private void registerRoutes(Javalin app) {
        app.get("/search", ctx -> {
            SearchRequest request = SearchRequest.parse(
                    singleQueryParam(ctx, "q"),
                    singleQueryParam(ctx, "author"),
                    singleQueryParam(ctx, "language"),
                    singleQueryParam(ctx, "year"),
                    singleQueryParam(ctx, "offset"),
                    singleQueryParam(ctx, "limit"));
            long startNanos = System.nanoTime();
            try {
                LocalDatamartStore.VersionedSearch result = store.search(request);
                queriesServed.incrementAndGet();
                LOG.info("search q='{}' -> {} result(s), local index version {} ({} ms)",
                        request.query(),
                        result.response().total(),
                        result.indexVersion(),
                        (System.nanoTime() - startNanos) / 1_000_000L);
                ctx.header(INDEX_VERSION_HEADER, String.valueOf(result.indexVersion()));
                ctx.contentType("application/json; charset=utf-8").result(Json.write(result.response()));
            } catch (SQLException e) {
                throw new ApiException(503, "datamart_unavailable", "local datamart query failed: " + e.getMessage());
            }
        });

        app.get("/search/filters", ctx -> {
            try {
                long version = store.localVersion();
                SearchCatalog.FilterChoices filters = store.filters();
                ctx.header(INDEX_VERSION_HEADER, String.valueOf(version));
                ctx.contentType("application/json; charset=utf-8").result(Json.write(filters));
            } catch (SQLException e) {
                throw new ApiException(503, "datamart_unavailable", "local datamart filters failed: " + e.getMessage());
            }
        });

        app.get("/books/{book_id}", ctx -> {
            long id = parseBookId(ctx.pathParam("book_id"));
            try {
                long version = store.localVersion();
                SearchCatalog.BookDetails details = store.book(id)
                        .orElseThrow(() -> new ApiException(404, "not_found", "book " + id + " was not found"));
                ctx.header(INDEX_VERSION_HEADER, String.valueOf(version));
                ctx.contentType("application/json; charset=utf-8").result(Json.write(details));
            } catch (SQLException e) {
                throw new ApiException(503, "datamart_unavailable", "local datamart book read failed: " + e.getMessage());
            }
        });

        app.get(SNAPSHOT_ROUTE, this::streamSnapshot);

        app.get(STATS_ROUTE, ctx -> {
            long published = coordinator.publishedVersion();
            Map<String, Object> payload = new LinkedHashMap<>(store.localMetrics(published, maxLag));
            payload.put("node_id", workerConfig.nodeId());
            payload.put("worker_id", workerConfig.workerId());
            payload.put("ready", notReadyReason().isEmpty());
            payload.put("bootstrapping", bootstrapping.get());
            payload.put("queries", queriesServed.get());
            payload.put("cluster", coordinator.clusterIndexSummary());
            ctx.contentType("application/json; charset=utf-8").result(Json.write(payload));
        });

        app.get(EXPORT_ROUTE, ctx -> {
            try {
                long version = store.localVersion();
                ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                store.exportCanonical(bytes);
                ctx.header(INDEX_VERSION_HEADER, String.valueOf(version));
                ctx.contentType("application/json; charset=utf-8").result(bytes.toByteArray());
            } catch (SQLException e) {
                throw new ApiException(503, "datamart_unavailable", "canonical export failed: " + e.getMessage());
            }
        });
    }

    private void streamSnapshot(Context ctx) throws IOException {
        LocalDatamartStore.SnapshotExport snapshot;
        try {
            snapshot = store.createSnapshotFile();
        } catch (IllegalStateException e) {
            throw new ApiException(503, "snapshot_not_ready", e.getMessage());
        } catch (SQLException e) {
            throw new ApiException(503, "snapshot_failed", "cannot build SQLite snapshot: " + e.getMessage());
        }

        try {
            long sizeBytes = Files.size(snapshot.file());
            ctx.status(200);
            ctx.header(INDEX_VERSION_HEADER, String.valueOf(snapshot.version()));
            ctx.contentType("application/octet-stream");
            ctx.res().setContentLengthLong(sizeBytes);
            Files.copy(snapshot.file(), ctx.res().getOutputStream());
            ctx.res().getOutputStream().flush();
        } finally {
            Files.deleteIfExists(snapshot.file());
        }
    }

    private void runSyncLoop() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                syncWakeup.tryAcquire(syncIntervalMs, TimeUnit.MILLISECONDS);
                syncWakeup.drainPermits();
                if (!running.get()) {
                    return;
                }
                synchronizeLocalDatamart();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (HazelcastInstanceNotActiveException e) {
                if (running.get()) {
                    LOG.error("design A search sync stops: cluster member is no longer active");
                }
                return;
            } catch (Exception e) {
                if (running.get()) {
                    LOG.warn("design A search sync iteration error: {}", e.toString());
                }
            }
        }
    }

    private void synchronizeLocalDatamart() throws SQLException {
        String currentEndpoint = resolveHttpEndpoint();
        if (currentEndpoint != null && !currentEndpoint.equals(lastReportedEndpoint)) {
            reportCurrentWorkerState();
        }

        boolean madeProgress = false;
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            long published = coordinator.publishedVersion();
            long local = store.localVersion();
            if (local >= published) {
                break;
            }

            long nextVersion = local + 1L;
            Optional<IndexDelta> nextDelta = coordinator.getDelta(nextVersion);
            if (nextDelta.isPresent()) {
                IndexDelta delta = nextDelta.get();
                long applyMs = store.applyDelta(delta);
                madeProgress = true;
                reportCurrentWorkerState();
                LOG.info("applied index delta v{} ({} book(s)) in {} ms (disk {} bytes)",
                        delta.version(), delta.bookCount(), applyMs, store.diskBytes());
                continue;
            }

            long compacted = coordinator.compactedVersion();
            if (nextVersion <= compacted) {
                if (bootstrapSnapshotFromPeers(nextVersion)) {
                    madeProgress = true;
                    continue;
                }
            }
            break;
        }

        reportCurrentWorkerState();
        if (madeProgress || store.localVersion() > 0L) {
            coordinator.compactAppliedDeltas();
        }
    }

    private boolean bootstrapSnapshotFromPeers(long minimumVersion) {
        List<IndexDelta.WorkerIndexState> peers = coordinator.findSnapshotPeers(workerConfig.workerId(), minimumVersion);
        if (peers.isEmpty()) {
            LOG.warn("local version {} needs compacted delta {}, waiting for a ready snapshot peer",
                    store.localVersion(), minimumVersion);
            return false;
        }

        bootstrapping.set(true);
        reportCurrentWorkerState();
        try {
            for (IndexDelta.WorkerIndexState peer : peers) {
                if (!running.get() || Thread.currentThread().isInterrupted()) {
                    return false;
                }
                if (tryDownloadAndInstallFromPeer(peer, minimumVersion)) {
                    return true;
                }
            }
            return false;
        } finally {
            bootstrapping.set(false);
            reportCurrentWorkerState();
        }
    }

    private boolean tryDownloadAndInstallFromPeer(IndexDelta.WorkerIndexState peer, long minimumVersion) {
        Path stagingFile = null;
        try {
            stagingFile = store.newStagingFile("peer-" + peer.workerId());
            URI uri = URI.create("http://" + peer.httpEndpoint() + SNAPSHOT_ROUTE);
            HttpRequest request = HttpRequest.newBuilder(uri)
                    .timeout(Duration.ofMillis(snapshotTimeoutMs))
                    .GET()
                    .build();

            HttpResponse<Path> response = snapshotClient.send(request, HttpResponse.BodyHandlers.ofFile(stagingFile));
            if (response.statusCode() != 200) {
                Files.deleteIfExists(stagingFile);
                LOG.warn("snapshot peer {}/{} ({}) answered HTTP {}",
                        peer.nodeId(), peer.workerId(), peer.httpEndpoint(), response.statusCode());
                return false;
            }

            Long headerVersion = parseVersionHeader(response.headers().firstValue(INDEX_VERSION_HEADER).orElse(null));
            if (headerVersion != null && headerVersion < minimumVersion) {
                Files.deleteIfExists(stagingFile);
                return false;
            }

            long installedVersion = store.installSnapshot(stagingFile, headerVersion);
            LOG.info("bootstrapped datamart snapshot v{} from peer {}/{} ({}, {} bytes on disk)",
                    installedVersion, peer.nodeId(), peer.workerId(), peer.httpEndpoint(), store.diskBytes());
            return installedVersion >= minimumVersion;
        } catch (InterruptedException e) {
            deleteQuietly(stagingFile);
            Thread.currentThread().interrupt();
            return false;
        } catch (IOException | SQLException | RuntimeException e) {
            deleteQuietly(stagingFile);
            LOG.warn("snapshot bootstrap from peer {}/{} ({}) failed: {}",
                    peer.nodeId(), peer.workerId(), peer.httpEndpoint(), e.toString());
            return false;
        }
    }

    private void reportCurrentWorkerState() {
        if (coordinator == null || store == null || hazelcast == null || !hazelcast.getLifecycleService().isRunning()) {
            return;
        }
        String endpoint = resolveHttpEndpoint();
        long booksCount = 0L;
        try {
            Datamart.Stats stats = store.datamartStats();
            booksCount = stats.books();
        } catch (SQLException | IllegalStateException ignored) {
        }
        boolean ready = notReadyReason().isEmpty();
        IndexDelta.WorkerIndexState state = new IndexDelta.WorkerIndexState(
                workerConfig.workerId(),
                workerConfig.nodeId(),
                endpoint,
                store.localVersion(),
                store.lastApplyMs(),
                store.totalApplyMs(),
                store.deltasApplied(),
                store.snapshotsInstalled(),
                store.diskBytes(),
                booksCount,
                ready,
                System.currentTimeMillis());
        coordinator.reportAppliedState(state);
        this.lastReportedEndpoint = endpoint;
    }

    private String resolveHttpEndpoint() {
        int port = workerConfig.httpPort();
        if (httpServer != null) {
            try {
                int boundPort = httpServer.port();
                if (boundPort > 0) {
                    port = boundPort;
                }
            } catch (RuntimeException ignored) {
            }
        }
        if (port <= 0) {
            return null;
        }
        return workerConfig.advertiseHost() + ":" + port;
    }

    private static Long parseVersionHeader(String rawHeader) {
        if (rawHeader == null || rawHeader.isBlank()) {
            return null;
        }
        try {
            return Long.parseLong(rawHeader.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("invalid " + INDEX_VERSION_HEADER + " header: " + rawHeader, e);
        }
    }

    private static String singleQueryParam(Context ctx, String name) {
        if (ctx.queryParams(name).size() > 1) {
            throw new BadRequestException("invalid_parameter", name + " must be specified only once");
        }
        return ctx.queryParam(name);
    }

    private static long parseBookId(String raw) {
        if (raw != null && raw.matches("[0-9]+")) {
            try {
                long id = Long.parseLong(raw);
                if (id > 0L) {
                    return id;
                }
            } catch (NumberFormatException ignored) {
            }
        }
        throw new BadRequestException("invalid_book_id", "book_id must be a positive integer");
    }

    private static int validatePositive(String key, int value) {
        if (value <= 0) {
            throw new ConfigException("configuration key '" + key + "' must be positive, got " + value);
        }
        return value;
    }

    private static int validateNonNegative(String key, int value) {
        if (value < 0) {
            throw new ConfigException("configuration key '" + key + "' must not be negative, got " + value);
        }
        return value;
    }

    private static void deleteQuietly(Path file) {
        if (file != null) {
            try {
                Files.deleteIfExists(file);
            } catch (IOException ignored) {
            }
        }
    }
}
