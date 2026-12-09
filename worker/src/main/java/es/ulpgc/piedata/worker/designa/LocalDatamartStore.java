package es.ulpgc.piedata.worker.designa;

import es.ulpgc.piedata.common.datamart.Datamart;
import es.ulpgc.piedata.search.SearchCatalog;
import es.ulpgc.piedata.search.SearchRequest;
import es.ulpgc.piedata.search.SearchService;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Stream;

public final class LocalDatamartStore implements AutoCloseable {

    public record VersionedSearch(long indexVersion, SearchService.SearchResponse response) {
    }

    public record SnapshotExport(Path file, long version) {
    }

    private final Path dataDir;
    private final Path datamartFile;
    private final Path snapshotStagingDir;
    private final int cacheMb;
    private final SearchService searchService;
    private final SearchCatalog searchCatalog;
    private final ReentrantReadWriteLock fileSwapLock = new ReentrantReadWriteLock();
    private final Object writerMonitor = new Object();

    private Datamart writer;
    private volatile long localVersion;
    private volatile long lastApplyMs;
    private volatile long lastAppliedAtMs;
    private final AtomicLong totalApplyMs = new AtomicLong();
    private final AtomicLong deltasApplied = new AtomicLong();
    private final AtomicLong snapshotsInstalled = new AtomicLong();
    private volatile boolean closed;

    private LocalDatamartStore(Path dataDir, Path datamartFile, Path snapshotStagingDir, int cacheMb, Datamart writer)
            throws SQLException {
        this.dataDir = dataDir;
        this.datamartFile = datamartFile;
        this.snapshotStagingDir = snapshotStagingDir;
        this.cacheMb = cacheMb;
        this.writer = writer;
        this.searchService = new SearchService(dataDir);
        this.searchCatalog = new SearchCatalog(dataDir);
        this.localVersion = writer.appliedVersion();
    }

    public static LocalDatamartStore open(Path dataDir, int cacheMb) throws IOException, SQLException {
        Objects.requireNonNull(dataDir, "dataDir must not be null");
        if (cacheMb < 1) {
            throw new IllegalArgumentException("cacheMb must be positive, got " + cacheMb);
        }
        Path normalizedDir = dataDir.toAbsolutePath().normalize();
        Path dbFile = Datamart.defaultFile(normalizedDir);
        Path stagingDir = normalizedDir.resolve("datamarts").resolve("snapshots");
        Files.createDirectories(stagingDir);
        Datamart openedWriter = Datamart.open(dbFile, Clock.systemUTC(), cacheMb);
        return new LocalDatamartStore(normalizedDir, dbFile, stagingDir, cacheMb, openedWriter);
    }

    public Path datamartFile() {
        return datamartFile;
    }

    public Path newStagingFile(String prefix) throws IOException {
        Files.createDirectories(snapshotStagingDir);
        return snapshotStagingDir.resolve(prefix + "-" + UUID.randomUUID() + ".db");
    }

    public long localVersion() {
        return localVersion;
    }

    public long lastApplyMs() {
        return lastApplyMs;
    }

    public long totalApplyMs() {
        return totalApplyMs.get();
    }

    public long deltasApplied() {
        return deltasApplied.get();
    }

    public long snapshotsInstalled() {
        return snapshotsInstalled.get();
    }

    public long applyDelta(IndexDelta delta) throws SQLException {
        Objects.requireNonNull(delta, "delta must not be null");
        fileSwapLock.readLock().lock();
        try {
            synchronized (writerMonitor) {
                ensureOpen();
                if (delta.version() <= localVersion) {
                    return 0L;
                }
                long startNanos = System.nanoTime();
                writer.writeAll(delta.toIndexedBooks(), delta.version());
                long elapsedMs = Math.max(0L, (System.nanoTime() - startNanos) / 1_000_000L);
                this.localVersion = delta.version();
                this.lastApplyMs = elapsedMs;
                this.totalApplyMs.addAndGet(elapsedMs);
                this.deltasApplied.incrementAndGet();
                this.lastAppliedAtMs = System.currentTimeMillis();
                return elapsedMs;
            }
        } finally {
            fileSwapLock.readLock().unlock();
        }
    }

    public SnapshotExport createSnapshotFile() throws IOException, SQLException {
        fileSwapLock.readLock().lock();
        try {
            synchronized (writerMonitor) {
                ensureOpen();
                if (localVersion <= 0L) {
                    throw new IllegalStateException("local datamart has no applied version to snapshot");
                }
                Path snapshotPath = newStagingFile("export-v" + localVersion);
                long capturedVersion = writer.snapshotTo(snapshotPath);
                if (capturedVersion <= 0L) {
                    Files.deleteIfExists(snapshotPath);
                    throw new IllegalStateException("snapshot captured empty version " + capturedVersion);
                }
                return new SnapshotExport(snapshotPath, capturedVersion);
            }
        } finally {
            fileSwapLock.readLock().unlock();
        }
    }

    public long installSnapshot(Path downloadedFile, Long expectedVersion) throws IOException, SQLException {
        Objects.requireNonNull(downloadedFile, "downloadedFile must not be null");
        if (!Files.isRegularFile(downloadedFile)) {
            throw new IOException("downloaded snapshot file does not exist: " + downloadedFile);
        }

        long startNanos = System.nanoTime();
        long verifiedVersion;
        try {
            verifiedVersion = verifySnapshotFile(downloadedFile, expectedVersion);
        } catch (IOException | SQLException | RuntimeException e) {
            Files.deleteIfExists(downloadedFile);
            throw e;
        }

        fileSwapLock.writeLock().lock();
        try {
            synchronized (writerMonitor) {
                ensureOpen();
                if (verifiedVersion <= localVersion) {
                    Files.deleteIfExists(downloadedFile);
                    return localVersion;
                }
                if (writer != null) {
                    writer.close();
                    writer = null;
                }
                try {
                    Files.deleteIfExists(Path.of(datamartFile + "-wal"));
                    Files.deleteIfExists(Path.of(datamartFile + "-shm"));
                    replaceFile(downloadedFile, datamartFile);
                    writer = Datamart.open(datamartFile, Clock.systemUTC(), cacheMb);
                    long reopenedVersion = writer.appliedVersion();
                    if (reopenedVersion != verifiedVersion) {
                        throw new SQLException("reopened snapshot version " + reopenedVersion
                                + " differs from verified version " + verifiedVersion);
                    }
                    long elapsedMs = Math.max(0L, (System.nanoTime() - startNanos) / 1_000_000L);
                    this.localVersion = reopenedVersion;
                    this.lastApplyMs = elapsedMs;
                    this.totalApplyMs.addAndGet(elapsedMs);
                    this.snapshotsInstalled.incrementAndGet();
                    this.lastAppliedAtMs = System.currentTimeMillis();
                    return reopenedVersion;
                } catch (IOException | SQLException | RuntimeException swapError) {
                    Files.deleteIfExists(downloadedFile);
                    if (writer == null && Files.exists(datamartFile)) {
                        try {
                            writer = Datamart.open(datamartFile, Clock.systemUTC(), cacheMb);
                            this.localVersion = writer.appliedVersion();
                        } catch (SQLException reopenFailure) {
                            swapError.addSuppressed(reopenFailure);
                        }
                    }
                    throw swapError;
                }
            }
        } finally {
            fileSwapLock.writeLock().unlock();
        }
    }

    public VersionedSearch search(SearchRequest request) throws SQLException {
        Objects.requireNonNull(request, "request must not be null");
        fileSwapLock.readLock().lock();
        try {
            ensureOpen();
            long versionSnapshot = this.localVersion;
            SearchService.SearchResponse response = searchService.search(request);
            return new VersionedSearch(versionSnapshot, response);
        } finally {
            fileSwapLock.readLock().unlock();
        }
    }

    public SearchCatalog.FilterChoices filters() throws SQLException {
        fileSwapLock.readLock().lock();
        try {
            ensureOpen();
            return searchCatalog.filters();
        } finally {
            fileSwapLock.readLock().unlock();
        }
    }

    public Optional<SearchCatalog.BookDetails> book(long bookId) throws SQLException {
        fileSwapLock.readLock().lock();
        try {
            ensureOpen();
            return searchCatalog.book(bookId);
        } finally {
            fileSwapLock.readLock().unlock();
        }
    }

    public void exportCanonical(OutputStream out) throws SQLException {
        Objects.requireNonNull(out, "out must not be null");
        fileSwapLock.readLock().lock();
        try {
            synchronized (writerMonitor) {
                ensureOpen();
                writer.exportCanonical(out);
            }
        } finally {
            fileSwapLock.readLock().unlock();
        }
    }

    public Datamart.Stats datamartStats() throws SQLException {
        fileSwapLock.readLock().lock();
        try {
            synchronized (writerMonitor) {
                ensureOpen();
                return writer.stats();
            }
        } finally {
            fileSwapLock.readLock().unlock();
        }
    }

    public long diskBytes() {
        return fileSizeOrZero(datamartFile)
                + fileSizeOrZero(Path.of(datamartFile + "-wal"))
                + fileSizeOrZero(Path.of(datamartFile + "-shm"));
    }

    public Map<String, Object> localMetrics(long publishedVersion, int maxLag) {
        long version = this.localVersion;
        long bytes = diskBytes();
        long appliedCount = deltasApplied.get();
        long cumulativeApplyMs = totalApplyMs.get();
        long appliedAt = this.lastAppliedAtMs;

        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("design", "A");
        stats.put("datamart_path", datamartFile.toString());
        stats.put("local_version", version);
        stats.put("published_version", publishedVersion);
        stats.put("lag", Math.max(0L, publishedVersion - version));
        stats.put("max_lag", maxLag);
        stats.put("last_apply_ms", lastApplyMs);
        stats.put("total_apply_ms", cumulativeApplyMs);
        stats.put("avg_apply_ms", appliedCount == 0L ? 0.0 : (double) cumulativeApplyMs / appliedCount);
        stats.put("deltas_applied", appliedCount);
        stats.put("snapshots_installed", snapshotsInstalled.get());
        stats.put("last_applied_at", appliedAt == 0L ? null : Instant.ofEpochMilli(appliedAt).toString());
        stats.put("disk_bytes", bytes);
        stats.put("disk_size_mb", bytes / (1024.0 * 1024.0));
        try {
            Datamart.Stats dbStats = datamartStats();
            stats.put("books_indexed", dbStats.books());
            stats.put("terms", dbStats.terms());
            stats.put("postings", dbStats.postings());
            stats.put("last_indexed_at", dbStats.lastIndexedAt());
        } catch (SQLException | IllegalStateException e) {
            stats.put("books_indexed", 0L);
            stats.put("terms", 0L);
            stats.put("postings", 0L);
            stats.put("last_indexed_at", null);
        }
        return stats;
    }

    @Override
    public void close() {
        fileSwapLock.writeLock().lock();
        try {
            synchronized (writerMonitor) {
                closed = true;
                if (writer != null) {
                    try {
                        writer.close();
                    } catch (SQLException ignored) {
                    } finally {
                        writer = null;
                    }
                }
            }
            cleanupStagingFiles();
        } finally {
            fileSwapLock.writeLock().unlock();
        }
    }

    private void ensureOpen() {
        if (closed || writer == null) {
            throw new IllegalStateException("LocalDatamartStore for " + dataDir + " is closed");
        }
    }

    private static long verifySnapshotFile(Path snapshotFile, Long expectedVersion) throws IOException, SQLException {
        String url = "jdbc:sqlite:" + snapshotFile.toAbsolutePath().normalize().toUri().toASCIIString() + "?mode=ro";
        try (Connection conn = DriverManager.getConnection(url)) {
            try (Statement stmt = conn.createStatement();
                 ResultSet check = stmt.executeQuery("PRAGMA quick_check")) {
                if (!check.next() || !"ok".equalsIgnoreCase(check.getString(1))) {
                    String detail = check.isBeforeFirst() ? "empty result" : check.getString(1);
                    throw new IOException("snapshot failed SQLite quick_check: " + detail);
                }
            }
            long version;
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT value FROM schema_info WHERE key = 'applied_version'");
                 ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    throw new IOException("snapshot is missing applied_version in schema_info");
                }
                try {
                    version = Long.parseLong(rs.getString(1).trim());
                } catch (NumberFormatException e) {
                    throw new IOException("snapshot has non-numeric applied_version", e);
                }
            }
            if (version <= 0L) {
                throw new IOException("snapshot applied_version must be positive, got " + version);
            }
            if (expectedVersion != null && expectedVersion > 0L && version != expectedVersion) {
                throw new IOException("snapshot version " + version + " does not match header " + expectedVersion);
            }
            return version;
        }
    }

    private static void replaceFile(Path source, Path destination) throws IOException {
        Path parent = destination.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        try {
            Files.move(source, destination, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(source, destination, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static long fileSizeOrZero(Path file) {
        try {
            return Files.size(file);
        } catch (NoSuchFileException e) {
            return 0L;
        } catch (IOException e) {
            return 0L;
        }
    }

    private void cleanupStagingFiles() {
        if (!Files.isDirectory(snapshotStagingDir)) {
            return;
        }
        try (Stream<Path> files = Files.list(snapshotStagingDir)) {
            files.forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException ignored) {
                }
            });
        } catch (IOException ignored) {
        }
    }
}
