package es.ulpgc.piedata.worker.coord;

import java.io.Serial;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * One crawled book in the {@code documents} map (docs/COORDINATION.md §4): header and body as
 * produced by the Stage 2 splitter, their SHA-256 checksums and who stored them.
 */
public final class Document implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    private final long bookId;
    private final String header;
    private final String body;
    private final String headerSha256;
    private final String bodySha256;
    private final String crawledByNode;
    private final String crawledByWorker;
    private final long storedAtMs;

    private Document(long bookId, String header, String body, String headerSha256, String bodySha256,
                     String crawledByNode, String crawledByWorker, long storedAtMs) {
        this.bookId = bookId;
        this.header = header;
        this.body = body;
        this.headerSha256 = headerSha256;
        this.bodySha256 = bodySha256;
        this.crawledByNode = crawledByNode;
        this.crawledByWorker = crawledByWorker;
        this.storedAtMs = storedAtMs;
    }

    public static Document of(long bookId, String header, String body, String node, String worker) {
        return new Document(bookId, header, body, sha256(header), sha256(body), node, worker, System.currentTimeMillis());
    }

    /** True if header and body still match their checksums. */
    public boolean verify() {
        return headerSha256.equals(sha256(header)) && bodySha256.equals(sha256(body));
    }

    public static String sha256(String text) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }

    public long getBookId() {
        return bookId;
    }

    public String getHeader() {
        return header;
    }

    public String getBody() {
        return body;
    }

    public String getHeaderSha256() {
        return headerSha256;
    }

    public String getBodySha256() {
        return bodySha256;
    }

    public String getCrawledByNode() {
        return crawledByNode;
    }

    public String getCrawledByWorker() {
        return crawledByWorker;
    }

    public long getStoredAtMs() {
        return storedAtMs;
    }

    /** JSON view without the texts, for admin routes and reconciliation (#9). */
    public Map<String, Object> summary() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("book_id", bookId);
        m.put("header_sha256", headerSha256);
        m.put("body_sha256", bodySha256);
        m.put("header_chars", header.length());
        m.put("body_chars", body.length());
        m.put("crawled_by_node", crawledByNode);
        m.put("crawled_by_worker", crawledByWorker);
        m.put("stored_at", Instant.ofEpochMilli(storedAtMs).toString());
        return m;
    }
}
