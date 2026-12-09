package es.ulpgc.piedata.worker.crawl;

import es.ulpgc.piedata.ingestion.download.BookNotFoundException;
import es.ulpgc.piedata.ingestion.download.GutenbergDownloader;
import es.ulpgc.piedata.ingestion.split.BookSplitter;
import es.ulpgc.piedata.ingestion.split.MarkersNotFoundException;
import es.ulpgc.piedata.ingestion.split.SplitResult;
import es.ulpgc.piedata.worker.coord.Coordination;
import es.ulpgc.piedata.worker.coord.Document;
import es.ulpgc.piedata.worker.coord.PermanentTaskException;
import es.ulpgc.piedata.worker.coord.Task;
import es.ulpgc.piedata.worker.coord.TaskHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.Optional;

public final class CrawlTaskHandler implements TaskHandler {

    private static final Logger LOG = LoggerFactory.getLogger(CrawlTaskHandler.class);

    public static final String FAILURE_NOT_FOUND = "NOT_FOUND";
    public static final String FAILURE_NO_MARKERS = "NO_MARKERS";
    public static final String FAILURE_INVALID_BOOK_ID = "INVALID_BOOK_ID";

    private final GutenbergDownloader downloader;
    private final BookSplitter splitter;
    private final Coordination coordination;
    private final CrawlMetrics metrics;
    private final String nodeId;
    private final String workerId;

    public CrawlTaskHandler(
            GutenbergDownloader downloader,
            BookSplitter splitter,
            Coordination coordination,
            CrawlMetrics metrics,
            String nodeId,
            String workerId
    ) {
        this.downloader = Objects.requireNonNull(downloader, "downloader must not be null");
        this.splitter = Objects.requireNonNull(splitter, "splitter must not be null");
        this.coordination = Objects.requireNonNull(coordination, "coordination must not be null");
        this.metrics = Objects.requireNonNull(metrics, "metrics must not be null");
        this.nodeId = requireNonBlank(nodeId, "nodeId");
        this.workerId = requireNonBlank(workerId, "workerId");
    }

    @Override
    public void handle(Task task) throws Exception {
        Objects.requireNonNull(task, "task must not be null");
        metrics.recordClaim(System.currentTimeMillis());
        long bookId = validateBookId(task.getBookId());

        try {
            Optional<Document> existing = findVerifiedStoredDocument(bookId);
            if (existing.isPresent()) {
                coordination.storeDocumentAndQueueIndex(existing.get(), task.getJobId());
                metrics.recordSkippedAlreadyStored(System.currentTimeMillis());
                LOG.info("skipped download of book {}: verified document already stored by {}/{}",
                        bookId, existing.get().getCrawledByNode(), existing.get().getCrawledByWorker());
                return;
            }

            long startNanos = System.nanoTime();
            String rawText = downloadRawBook(bookId);
            SplitResult split = splitRawBook(bookId, rawText);
            Document document = buildVerifiedDocument(bookId, split);
            coordination.storeDocumentAndQueueIndex(document, task.getJobId());

            long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000;
            long rawBytes = utf8ByteLength(rawText);
            long documentBytes = utf8ByteLength(document.getHeader()) + utf8ByteLength(document.getBody());
            metrics.recordStored(rawBytes, documentBytes, elapsedMs, System.currentTimeMillis());
            LOG.info("stored book {} (header {} chars, body {} chars) in {} ms",
                    bookId, document.getHeader().length(), document.getBody().length(), elapsedMs);
        } catch (PermanentTaskException | InterruptedException e) {
            throw e;
        } catch (IOException | RuntimeException e) {
            metrics.recordTransientFailure();
            throw e;
        }
    }

    private long validateBookId(long bookId) throws PermanentTaskException {
        if (bookId <= 0L) {
            metrics.recordPermanentFailure(FAILURE_INVALID_BOOK_ID);
            throw new PermanentTaskException(FAILURE_INVALID_BOOK_ID, "book id must be positive: " + bookId);
        }
        return bookId;
    }

    private Optional<Document> findVerifiedStoredDocument(long bookId) {
        Optional<Document> stored = coordination.documents().get(bookId);
        if (stored.isEmpty()) {
            return Optional.empty();
        }
        if (!stored.get().verify()) {
            LOG.warn("stored document {} failed SHA-256 verification and will be re-downloaded", bookId);
            return Optional.empty();
        }
        return stored;
    }

    private String downloadRawBook(long bookId) throws PermanentTaskException, IOException, InterruptedException {
        try {
            return downloader.download(bookId);
        } catch (BookNotFoundException e) {
            metrics.recordPermanentFailure(FAILURE_NOT_FOUND);
            throw new PermanentTaskException(FAILURE_NOT_FOUND, e.getMessage());
        }
    }

    private SplitResult splitRawBook(long bookId, String rawText) throws PermanentTaskException {
        try {
            return splitter.split(rawText);
        } catch (MarkersNotFoundException e) {
            metrics.recordPermanentFailure(FAILURE_NO_MARKERS);
            throw new PermanentTaskException(FAILURE_NO_MARKERS, "book " + bookId + ": " + e.getMessage());
        }
    }

    private Document buildVerifiedDocument(long bookId, SplitResult split) {
        Document document = Document.of(bookId, split.header(), split.body(), nodeId, workerId);
        if (!document.verify()) {
            throw new IllegalStateException("checksum verification failed for newly split book " + bookId);
        }
        return document;
    }

    private static long utf8ByteLength(String text) {
        return text.getBytes(StandardCharsets.UTF_8).length;
    }

    private static String requireNonBlank(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
        return value;
    }
}
