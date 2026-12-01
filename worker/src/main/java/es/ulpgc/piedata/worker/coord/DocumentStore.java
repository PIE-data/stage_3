package es.ulpgc.piedata.worker.coord;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import es.ulpgc.piedata.common.datalake.HashLayout;
import es.ulpgc.piedata.ingestion.storage.AtomicWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Optional;

/**
 * The {@code documents} map (docs/COORDINATION.md §4): two copies in memory (owner + synchronous
 * backup on another member) plus a copy on the local disk of the worker that stored it, in the
 * Stage 2 hash layout under {@code data.dir}.
 */
public final class DocumentStore {

    private static final Logger LOG = LoggerFactory.getLogger(DocumentStore.class);
    public static final String MAP = "documents";

    private final IMap<Long, Document> map;
    private final Path dataDir;

    public DocumentStore(HazelcastInstance hz, Path dataDir) {
        this.map = hz.getMap(MAP);
        this.dataDir = dataDir;
    }

    /**
     * Stores the document. Returns after the in-memory owner and backup copies are written, so a
     * task created afterwards always finds its document even if one member is lost.
     */
    public void put(Document doc) {
        map.set(doc.getBookId(), doc);
        try {
            AtomicWriter.write(dataDir.resolve(HashLayout.headerPath(doc.getBookId())), doc.getHeader());
            AtomicWriter.write(dataDir.resolve(HashLayout.bodyPath(doc.getBookId())), doc.getBody());
        } catch (IOException e) {
            // The two in-memory copies are already written: the local copy is extra durability only.
            LOG.warn("local disk copy of book {} not written: {}", doc.getBookId(), e.toString());
        }
    }

    public Optional<Document> get(long bookId) {
        return Optional.ofNullable(map.get(bookId));
    }

    public boolean contains(long bookId) {
        return map.containsKey(bookId);
    }

    public int size() {
        return map.size();
    }
}
