package es.ulpgc.piedata.worker.designb;

import com.hazelcast.core.ReadOnly;
import com.hazelcast.map.EntryProcessor;

import java.io.Serial;
import java.util.HashMap;
import java.util.Map;

/**
 * EntryProcessors of design B. Each runs on the member that owns the term's partition (and again
 * on the backup): merges happen where the data is, without read-modify-write races between
 * indexers. All are deterministic and idempotent.
 */
final class IndexProcessors {

    private IndexProcessors() {
    }

    /**
     * Adds (or replaces) the postings of one book for every term of one partition group.
     * One instance is sent per partition with only that partition's terms.
     */
    static final class AddPostings implements EntryProcessor<String, TermPostings, Boolean> {
        @Serial
        private static final long serialVersionUID = 1L;
        private final long bookId;
        private final HashMap<String, int[]> positionsByTerm;

        AddPostings(long bookId, HashMap<String, int[]> positionsByTerm) {
            this.bookId = bookId;
            this.positionsByTerm = positionsByTerm;
        }

        @Override
        public Boolean process(Map.Entry<String, TermPostings> entry) {
            int[] positions = positionsByTerm.get(entry.getKey());
            if (positions == null) {
                return Boolean.FALSE;
            }
            TermPostings p = entry.getValue();
            if (p == null) {
                p = new TermPostings();
            }
            p.put(bookId, positions);
            entry.setValue(p);
            return Boolean.TRUE;
        }
    }

    /** Removes one book from the postings of the given terms; an emptied term disappears. */
    static final class RemoveBook implements EntryProcessor<String, TermPostings, Boolean> {
        @Serial
        private static final long serialVersionUID = 1L;
        private final long bookId;

        RemoveBook(long bookId) {
            this.bookId = bookId;
        }

        @Override
        public Boolean process(Map.Entry<String, TermPostings> entry) {
            TermPostings p = entry.getValue();
            if (p == null || !p.remove(bookId)) {
                return Boolean.FALSE;
            }
            entry.setValue(p.isEmpty() ? null : p);
            return Boolean.TRUE;
        }
    }

    /**
     * Distributed query step: computed on the term's owner, returns only book id to tf, so token
     * positions never travel over the network during a search.
     */
    static final class TermFrequencies implements EntryProcessor<String, TermPostings, HashMap<Long, Integer>>, ReadOnly {
        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        public HashMap<Long, Integer> process(Map.Entry<String, TermPostings> entry) {
            TermPostings p = entry.getValue();
            HashMap<Long, Integer> tf = new HashMap<>();
            if (p != null) {
                p.books().forEach((id, positions) -> tf.put(id, positions.length));
            }
            return tf;
        }

        @Override
        public EntryProcessor<String, TermPostings, HashMap<Long, Integer>> getBackupProcessor() {
            return null;   // read only: nothing to apply on the backup
        }
    }

    /** Increments the published index version; returns the new value. */
    static final class BumpVersion implements EntryProcessor<String, Long, Long> {
        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        public Long process(Map.Entry<String, Long> entry) {
            long next = (entry.getValue() == null ? 0L : entry.getValue()) + 1;
            entry.setValue(next);
            return next;
        }
    }
}
