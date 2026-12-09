package es.ulpgc.piedata.worker.designa;

import com.hazelcast.map.EntryProcessor;
import es.ulpgc.piedata.common.datamart.IndexedBook;
import es.ulpgc.piedata.common.metadata.BookMetadata;

import java.io.Serial;
import java.io.Serializable;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class IndexDelta implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    private final long version;
    private final ArrayList<BookEntry> books;
    private final String publishedByNode;
    private final String publishedByWorker;
    private final long publishedAtMs;

    private IndexDelta(
            long version,
            ArrayList<BookEntry> books,
            String publishedByNode,
            String publishedByWorker,
            long publishedAtMs
    ) {
        this.version = version;
        this.books = books;
        this.publishedByNode = publishedByNode;
        this.publishedByWorker = publishedByWorker;
        this.publishedAtMs = publishedAtMs;
    }

    public static IndexDelta of(
            long version,
            Collection<IndexedBook> indexedBooks,
            String publishedByNode,
            String publishedByWorker,
            long publishedAtMs
    ) {
        if (version <= 0L) {
            throw new IllegalArgumentException("delta version must be positive: " + version);
        }
        Objects.requireNonNull(indexedBooks, "indexedBooks must not be null");
        if (indexedBooks.isEmpty()) {
            throw new IllegalArgumentException("delta must contain at least one book");
        }
        String node = requireNonBlank(publishedByNode, "publishedByNode");
        String worker = requireNonBlank(publishedByWorker, "publishedByWorker");

        ArrayList<BookEntry> serializedBooks = new ArrayList<>(indexedBooks.size());
        for (IndexedBook book : indexedBooks) {
            serializedBooks.add(BookEntry.from(book));
        }
        return new IndexDelta(version, serializedBooks, node, worker, publishedAtMs);
    }

    public long version() {
        return version;
    }

    public int bookCount() {
        return books.size();
    }

    public String publishedByNode() {
        return publishedByNode;
    }

    public String publishedByWorker() {
        return publishedByWorker;
    }

    public long publishedAtMs() {
        return publishedAtMs;
    }

    public List<IndexedBook> toIndexedBooks() {
        List<IndexedBook> restored = new ArrayList<>(books.size());
        for (BookEntry entry : books) {
            restored.add(entry.toIndexedBook());
        }
        return restored;
    }

    private static String requireNonBlank(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
        return value;
    }

    public static final class BookEntry implements Serializable {

        @Serial
        private static final long serialVersionUID = 1L;

        private final long bookId;
        private final String title;
        private final String author;
        private final String language;
        private final String releaseDate;
        private final Integer releaseYear;
        private final String headerPath;
        private final String bodyPath;
        private final long bodyBytes;
        private final String sha256;
        private final int nTokens;
        private final String ingestedAt;
        private final LinkedHashMap<String, int[]> postings;

        private BookEntry(
                long bookId,
                String title,
                String author,
                String language,
                String releaseDate,
                Integer releaseYear,
                String headerPath,
                String bodyPath,
                long bodyBytes,
                String sha256,
                int nTokens,
                String ingestedAt,
                LinkedHashMap<String, int[]> postings
        ) {
            this.bookId = bookId;
            this.title = title;
            this.author = author;
            this.language = language;
            this.releaseDate = releaseDate;
            this.releaseYear = releaseYear;
            this.headerPath = headerPath;
            this.bodyPath = bodyPath;
            this.bodyBytes = bodyBytes;
            this.sha256 = sha256;
            this.nTokens = nTokens;
            this.ingestedAt = ingestedAt;
            this.postings = postings;
        }

        public static BookEntry from(IndexedBook book) {
            Objects.requireNonNull(book, "book must not be null");
            BookMetadata meta = Objects.requireNonNull(book.metadata(), "metadata must not be null");
            LinkedHashMap<String, int[]> copiedPostings = new LinkedHashMap<>(book.postings().size());
            book.postings().forEach((term, positions) -> copiedPostings.put(term, positions.clone()));
            return new BookEntry(
                    book.bookId(),
                    meta.title(),
                    meta.author(),
                    meta.language(),
                    meta.releaseDate(),
                    meta.releaseYear(),
                    book.headerPath(),
                    book.bodyPath(),
                    book.bodyBytes(),
                    book.sha256(),
                    book.nTokens(),
                    book.ingestedAt(),
                    copiedPostings);
        }

        public IndexedBook toIndexedBook() {
            BookMetadata metadata = new BookMetadata(title, author, language, releaseDate, releaseYear);
            Map<String, int[]> copiedPostings = new LinkedHashMap<>(postings.size());
            postings.forEach((term, positions) -> copiedPostings.put(term, positions.clone()));
            return new IndexedBook(
                    bookId,
                    metadata,
                    headerPath,
                    bodyPath,
                    bodyBytes,
                    sha256,
                    nTokens,
                    ingestedAt,
                    Collections.unmodifiableMap(copiedPostings));
        }
    }

    public static final class WorkerIndexState implements Serializable {

        @Serial
        private static final long serialVersionUID = 1L;

        private final String workerId;
        private final String nodeId;
        private final String httpEndpoint;
        private final long appliedVersion;
        private final long lastApplyMs;
        private final long totalApplyMs;
        private final long deltasApplied;
        private final long snapshotsInstalled;
        private final long diskBytes;
        private final long booksIndexed;
        private final boolean ready;
        private final long updatedAtMs;

        public WorkerIndexState(
                String workerId,
                String nodeId,
                String httpEndpoint,
                long appliedVersion,
                long lastApplyMs,
                long totalApplyMs,
                long deltasApplied,
                long snapshotsInstalled,
                long diskBytes,
                long booksIndexed,
                boolean ready,
                long updatedAtMs
        ) {
            this.workerId = requireNonBlank(workerId, "workerId");
            this.nodeId = requireNonBlank(nodeId, "nodeId");
            this.httpEndpoint = httpEndpoint;
            this.appliedVersion = Math.max(0L, appliedVersion);
            this.lastApplyMs = Math.max(0L, lastApplyMs);
            this.totalApplyMs = Math.max(0L, totalApplyMs);
            this.deltasApplied = Math.max(0L, deltasApplied);
            this.snapshotsInstalled = Math.max(0L, snapshotsInstalled);
            this.diskBytes = Math.max(0L, diskBytes);
            this.booksIndexed = Math.max(0L, booksIndexed);
            this.ready = ready;
            this.updatedAtMs = updatedAtMs;
        }

        public String workerId() {
            return workerId;
        }

        public String nodeId() {
            return nodeId;
        }

        public String httpEndpoint() {
            return httpEndpoint;
        }

        public long appliedVersion() {
            return appliedVersion;
        }

        public long lastApplyMs() {
            return lastApplyMs;
        }

        public long totalApplyMs() {
            return totalApplyMs;
        }

        public long deltasApplied() {
            return deltasApplied;
        }

        public long snapshotsInstalled() {
            return snapshotsInstalled;
        }

        public long diskBytes() {
            return diskBytes;
        }

        public long booksIndexed() {
            return booksIndexed;
        }

        public boolean ready() {
            return ready;
        }

        public long updatedAtMs() {
            return updatedAtMs;
        }

        public Map<String, Object> toMap() {
            Map<String, Object> map = new LinkedHashMap<>();
            map.put("worker_id", workerId);
            map.put("node_id", nodeId);
            map.put("http", httpEndpoint);
            map.put("local_version", appliedVersion);
            map.put("last_apply_ms", lastApplyMs);
            map.put("total_apply_ms", totalApplyMs);
            map.put("deltas_applied", deltasApplied);
            map.put("snapshots_installed", snapshotsInstalled);
            map.put("disk_bytes", diskBytes);
            map.put("disk_size_mb", diskBytes / (1024.0 * 1024.0));
            map.put("books_indexed", booksIndexed);
            map.put("ready", ready);
            map.put("updated_at", Instant.ofEpochMilli(updatedAtMs).toString());
            return map;
        }
    }

    public static final class BumpPublishedVersion implements EntryProcessor<String, Long, Long> {

        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        public Long process(Map.Entry<String, Long> entry) {
            long next = (entry.getValue() == null ? 0L : entry.getValue()) + 1L;
            entry.setValue(next);
            return next;
        }
    }

    public static final class AdvanceWatermark implements EntryProcessor<String, Long, Long> {

        @Serial
        private static final long serialVersionUID = 1L;

        private final long candidateVersion;

        public AdvanceWatermark(long candidateVersion) {
            this.candidateVersion = candidateVersion;
        }

        @Override
        public Long process(Map.Entry<String, Long> entry) {
            long current = entry.getValue() == null ? 0L : entry.getValue();
            long updated = Math.max(current, candidateVersion);
            entry.setValue(updated);
            return updated;
        }
    }
}
