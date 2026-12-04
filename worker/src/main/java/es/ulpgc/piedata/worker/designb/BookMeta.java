package es.ulpgc.piedata.worker.designb;

import es.ulpgc.piedata.common.metadata.BookMetadata;

import java.io.Serial;
import java.io.Serializable;

/**
 * A visible book of design B, stored in the replicated map {@code index.visible}: the metadata the
 * search API filters on and returns (Stage 2 {@code books} row), and who indexed it. A book is
 * visible to search exactly when it has an entry there (docs/INDEX.md §3.2).
 */
public record BookMeta(
        long bookId,
        String title,
        String author,
        String language,
        String releaseDate,
        Integer releaseYear,
        int nTokens,
        String bodySha256,
        long indexedAtMs,
        String indexedByNode,
        String indexedByWorker
) implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    static BookMeta of(long bookId, BookMetadata m, int nTokens, String bodySha256, String node, String worker) {
        return new BookMeta(bookId, m.title(), m.author(), m.language(), m.releaseDate(), m.releaseYear(),
                nTokens, bodySha256, System.currentTimeMillis(), node, worker);
    }
}
