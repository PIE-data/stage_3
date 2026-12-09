package es.ulpgc.piedata.worker.crawl;

import es.ulpgc.piedata.common.config.AppConfig;
import es.ulpgc.piedata.common.config.ConfigException;
import es.ulpgc.piedata.common.http.BadRequestException;
import es.ulpgc.piedata.common.json.Json;
import es.ulpgc.piedata.ingestion.download.GutenbergDownloader;
import es.ulpgc.piedata.ingestion.split.BookSplitter;
import es.ulpgc.piedata.worker.WorkerConfig;
import es.ulpgc.piedata.worker.WorkerContext;
import es.ulpgc.piedata.worker.coord.TaskRunner;
import es.ulpgc.piedata.worker.coord.TaskType;
import es.ulpgc.piedata.worker.roles.Role;
import es.ulpgc.piedata.worker.roles.RoleRunner;
import io.javalin.http.Context;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

public final class CrawlRole implements RoleRunner {

    private static final Logger LOG = LoggerFactory.getLogger(CrawlRole.class);

    public static final String KEY_SOURCE_URL = "crawl.source.url";
    public static final String KEY_THREADS = "crawl.threads";
    public static final String KEY_CONNECT_TIMEOUT_MS = "crawl.connect.timeout.ms";
    public static final String METRICS_ROUTE = "/admin/crawl/metrics";

    private static final String DEFAULT_SOURCE_URL = "https://www.gutenberg.org";
    private static final int DEFAULT_THREADS = 4;
    private static final int DEFAULT_CONNECT_TIMEOUT_MS = 10_000;

    private volatile TaskRunner runner;
    private volatile CrawlMetrics metrics;
    private volatile String sourceUrl;
    private volatile int threads;

    @Override
    public Role role() {
        return Role.CRAWL;
    }

    @Override
    public void start(WorkerContext context) {
        Objects.requireNonNull(context, "context must not be null");
        WorkerConfig cfg = context.config();
        AppConfig raw = cfg.raw();

        this.sourceUrl = validateHttpBaseUrl(raw.get(KEY_SOURCE_URL, DEFAULT_SOURCE_URL));
        this.threads = validatePositiveInt(KEY_THREADS, raw.getInt(KEY_THREADS, DEFAULT_THREADS));
        int connectTimeoutMs = validatePositiveInt(
                KEY_CONNECT_TIMEOUT_MS,
                raw.getInt(KEY_CONNECT_TIMEOUT_MS, DEFAULT_CONNECT_TIMEOUT_MS));

        HttpClient httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(connectTimeoutMs))
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();

        GutenbergDownloader downloader = new GutenbergDownloader(sourceUrl, httpClient);
        BookSplitter splitter = new BookSplitter();
        this.metrics = new CrawlMetrics(cfg.nodeId(), cfg.workerId(), sourceUrl, threads);
        CrawlTaskHandler handler = new CrawlTaskHandler(
                downloader, splitter, context.coordination(), metrics, cfg.nodeId(), cfg.workerId());

        this.runner = context.coordination().startRunner(TaskType.CRAWL, threads, handler);
        registerRoutes(context);
        LOG.info("crawl role started with {} thread(s), source={}", threads, sourceUrl);
    }

    public CrawlMetrics metrics() {
        return metrics;
    }

    @Override
    public Optional<String> notReadyReason() {
        if (runner == null || metrics == null) {
            return Optional.of("crawl role not started");
        }
        return Optional.empty();
    }

    @Override
    public Map<String, Object> status() {
        Map<String, Object> state = new LinkedHashMap<>();
        state.put("implemented", true);
        state.put("source_url", sourceUrl);
        state.put("threads", threads);
        TaskRunner activeRunner = this.runner;
        if (activeRunner != null) {
            state.put("tasks", activeRunner.status());
        }
        CrawlMetrics activeMetrics = this.metrics;
        if (activeMetrics != null) {
            state.put("metrics", activeMetrics.localSnapshot());
        }
        return state;
    }

    @Override
    public void close() {
        TaskRunner activeRunner = this.runner;
        if (activeRunner != null) {
            activeRunner.close();
        }
    }

    private void registerRoutes(WorkerContext context) {
        context.http().get(METRICS_ROUTE, httpCtx -> {
            String jobId = singleQueryParam(httpCtx, "job_id");
            Map<String, Object> report = metrics.clusterReport(context.hazelcast(), context.coordination(), jobId);
            httpCtx.contentType("application/json; charset=utf-8").result(Json.write(report));
        });
    }

    private static String singleQueryParam(Context ctx, String name) {
        if (ctx.queryParams(name).size() > 1) {
            throw new BadRequestException("invalid_parameter", name + " must be specified only once");
        }
        return ctx.queryParam(name);
    }

    private static int validatePositiveInt(String key, int value) {
        if (value <= 0) {
            throw new ConfigException("configuration key '" + key + "' must be positive, got " + value);
        }
        return value;
    }

    private static String validateHttpBaseUrl(String value) {
        if (value == null || value.isBlank()) {
            throw new ConfigException("configuration key '" + KEY_SOURCE_URL + "' must not be blank");
        }
        String trimmed = value.trim();
        try {
            URI uri = new URI(trimmed);
            String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
            if ((!scheme.equals("http") && !scheme.equals("https")) || uri.getHost() == null || uri.getHost().isBlank()) {
                throw new ConfigException("configuration key '" + KEY_SOURCE_URL
                        + "' must be a valid http(s) URL, got '" + value + "'");
            }
            return trimmed;
        } catch (URISyntaxException e) {
            throw new ConfigException("configuration key '" + KEY_SOURCE_URL
                    + "' is not a valid URI: '" + value + "'", e);
        }
    }
}
