package es.ulpgc.piedata.worker.designb;

import java.io.Serial;
import java.io.Serializable;
import java.util.Map;
import java.util.TreeMap;

/**
 * Value of one entry of {@code index.postings}: for one term, the books that contain it and the
 * token positions in each (Stage 1 SPEC §3.3). {@code tf} is the number of positions.
 *
 * <p>Books are kept in ascending id order, the order of the canonical export. The map is stored
 * in OBJECT format, so updates by EntryProcessor change it in place on the partition owner.
 */
public final class TermPostings implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    private final TreeMap<Long, int[]> books = new TreeMap<>();

    void put(long bookId, int[] positions) {
        books.put(bookId, positions);
    }

    boolean remove(long bookId) {
        return books.remove(bookId) != null;
    }

    boolean isEmpty() {
        return books.isEmpty();
    }

    /** Book id to positions, ascending ids (read-only view). */
    public Map<Long, int[]> books() {
        return java.util.Collections.unmodifiableMap(books);
    }

    public int size() {
        return books.size();
    }
}
