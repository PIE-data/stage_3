package es.ulpgc.piedata.worker.designa;

import es.ulpgc.piedata.common.config.AppConfig;
import es.ulpgc.piedata.common.config.ConfigException;
import es.ulpgc.piedata.common.datamart.BookIndexer;
import es.ulpgc.piedata.common.datamart.Datamart;
import es.ulpgc.piedata.common.datamart.IndexedBook;
import es.ulpgc.piedata.search.SearchRequest;
import es.ulpgc.piedata.worker.Worker;
import es.ulpgc.piedata.worker.WorkerConfig;
import es.ulpgc.piedata.worker.WorkerContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LocalDatamartStoreTest {

    @TempDir
    Path tempDir;

    private final List<Worker> activeWorkers = new ArrayList<>();

    @AfterEach
    void tearDown() {
        activeWorkers.forEach(Worker::close);
        activeWorkers.clear();
    }

    @Test
    void indexDeltaSerializesAndRestoresIndexedBooksBitIdentically() throws Exception {
        BookIndexer indexer = BookIndexer.standard();
        IndexedBook bookOne = indexer.index(
                101L,
                "Title: First Book\nAuthor: Jane Austen\nRelease date: March 4, 2001 [eBook #101]\nLanguage: English\n",
                "Truth universally acknowledged across every chapter.".getBytes(StandardCharsets.UTF_8),
                "datalake/101.header.txt",
                "datalake/101.body.txt",
                "2026-12-09T10:00:00Z");
        IndexedBook bookTwo = indexer.index(
                102L,
                "Title: Second Book\nAuthor: Jules Verne\nLanguage: French\n",
                "Voyage extraordinaire sous les mers profondes.".getBytes(StandardCharsets.UTF_8),
                "datalake/102.header.txt",
                "datalake/102.body.txt",
                "2026-12-09T10:01:00Z");

        IndexDelta original = IndexDelta.of(7L, List.of(bookOne, bookTwo), "lab-pc-01", "w-1", 1700000000000L);

        ByteArrayOutputStream outBytes = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(outBytes)) {
            oos.writeObject(original);
        }
        IndexDelta deserialized;
        try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(outBytes.toByteArray()))) {
            deserialized = (IndexDelta) ois.readObject();
        }

        assertEquals(7L, deserialized.version());
        assertEquals(2, deserialized.bookCount());
        assertEquals("lab-pc-01", deserialized.publishedByNode());
        assertEquals("w-1", deserialized.publishedByWorker());

        List<IndexedBook> restored = deserialized.toIndexedBooks();
        assertEquals(2, restored.size());
        assertEquals(bookOne.metadata(), restored.get(0).metadata());
        assertEquals(bookTwo.metadata(), restored.get(1).metadata());
        assertArrayEquals(
                bookOne.postings().get("universally"),
                restored.get(0).postings().get("universally"));
    }

    @Test
    void applyDeltaPersistsVersionInSameTransactionAndRejectsCorruptedSnapshotsSafely() throws Exception {
        BookIndexer indexer = BookIndexer.standard();
        IndexedBook bookOne = indexer.index(
                501L,
                "Title: Atomic Delta One\nAuthor: Ada Lovelace\nRelease date: June 1, 2004 [eBook #501]\nLanguage: English\n",
                "Analytical engine computation numbers.".getBytes(StandardCharsets.UTF_8),
                "datalake/501.header.txt",
                "datalake/501.body.txt",
                "2026-12-09T12:00:00Z");
        IndexedBook bookTwo = indexer.index(
                502L,
                "Title: Atomic Delta Two\nAuthor: Alan Turing\nRelease date: July 2, 2006 [eBook #502]\nLanguage: English\n",
                "Universal machine tape symbols.".getBytes(StandardCharsets.UTF_8),
                "datalake/502.header.txt",
                "datalake/502.body.txt",
                "2026-12-09T12:05:00Z");

        Path storeOneDir = tempDir.resolve("store-one");
        Path storeTwoDir = tempDir.resolve("store-two");

        try (LocalDatamartStore emptyStore = LocalDatamartStore.open(tempDir.resolve("empty-store"), 16)) {
            assertEquals(0L, emptyStore.localVersion());
            assertThrows(IllegalStateException.class, emptyStore::createSnapshotFile);
        }

        try (LocalDatamartStore sourceStore = LocalDatamartStore.open(storeOneDir, 16)) {
            sourceStore.applyDelta(IndexDelta.of(1L, List.of(bookOne), "lab-pc-01", "w1", System.currentTimeMillis()));
            assertEquals(1L, sourceStore.localVersion());
            assertEquals(1L, sourceStore.deltasApplied());
            assertTrue(sourceStore.diskBytes() > 0L);

            sourceStore.applyDelta(IndexDelta.of(1L, List.of(bookOne), "lab-pc-01", "w1", System.currentTimeMillis()));
            assertEquals(1L, sourceStore.deltasApplied());

            Path corruptedFile = tempDir.resolve("corrupted.db");
            Files.writeString(corruptedFile, "not a valid sqlite database file", StandardCharsets.UTF_8);
            assertThrows(Exception.class, () -> sourceStore.installSnapshot(corruptedFile, null));
            assertEquals(1L, sourceStore.localVersion());
            assertEquals(1, sourceStore.search(SearchRequest.parse("analytical", null, null, null, null, "10")).response().total());

            Path unversionedSqlite = tempDir.resolve("unversioned.db");
            try (Datamart rawDm = Datamart.open(unversionedSqlite)) {
                rawDm.write(bookTwo);
            }
            Path unversionedCopy = tempDir.resolve("unversioned-snap.db");
            Files.copy(unversionedSqlite, unversionedCopy);
            assertThrows(IOException.class, () -> sourceStore.installSnapshot(unversionedCopy, null));
            assertEquals(1L, sourceStore.localVersion());

            sourceStore.applyDelta(IndexDelta.of(2L, List.of(bookTwo), "lab-pc-01", "w1", System.currentTimeMillis()));
            assertEquals(2L, sourceStore.localVersion());

            LocalDatamartStore.SnapshotExport export = sourceStore.createSnapshotFile();
            assertEquals(2L, export.version());

            try (LocalDatamartStore targetStore = LocalDatamartStore.open(storeTwoDir, 16)) {
                Path mismatchedCopy = tempDir.resolve("mismatch.db");
                Files.copy(export.file(), mismatchedCopy);
                assertThrows(IOException.class, () -> targetStore.installSnapshot(mismatchedCopy, 99L));
                assertEquals(0L, targetStore.localVersion());

                long installed = targetStore.installSnapshot(export.file(), 2L);
                assertEquals(2L, installed);
                assertEquals(2L, targetStore.localVersion());
                assertEquals(1L, targetStore.snapshotsInstalled());
                assertEquals(1, targetStore.search(SearchRequest.parse("universal", null, null, null, null, "10")).response().total());
            }
        }

        try (LocalDatamartStore reopened = LocalDatamartStore.open(storeTwoDir, 16)) {
            assertEquals(2L, reopened.localVersion());
            assertEquals(1, reopened.search(SearchRequest.parse("analytical", null, null, null, null, "10")).response().total());
        }
    }

    @Test
    void rejectsInvalidDesignARoleConfigurations() throws Exception {
        Worker host = startHostWorker("cfg-host");

        assertInvalidIndexConfig(host, Map.of("index.threads", "0"));
        assertInvalidIndexConfig(host, Map.of("index.a.batch.size", "0"));
        assertInvalidIndexConfig(host, Map.of("index.a.batch.size", "-4"));
        assertInvalidIndexConfig(host, Map.of("index.a.batch.wait.ms", "-1"));

        assertInvalidSearchConfig(host, Map.of("index.max.lag", "-1"));
        assertInvalidSearchConfig(host, Map.of("index.a.sync.ms", "0"));
        assertInvalidSearchConfig(host, Map.of("index.a.cache.mb", "0"));
        assertInvalidSearchConfig(host, Map.of("index.a.snapshot.timeout.ms", "0"));
    }

    private Worker startHostWorker(String workerId) throws Exception {
        Map<String, String> env = new HashMap<>();
        env.put("WORKER_ROLES", "crawl");
        env.put("NODE_ID", "lab-pc-cfg");
        env.put("WORKER_ID", workerId);
        env.put("SERVER_PORT", "0");
        env.put("SERVER_BIND", "127.0.0.1");
        env.put("ADVERTISE_HOST", "127.0.0.1");
        env.put("HZ_CLUSTER_NAME", "design-a-unit-" + System.nanoTime());
        env.put("HZ_PORT", "6401");
        env.put("HZ_MEMBERS", "127.0.0.1");
        env.put("HZ_JOIN_WAIT_S", "1");
        env.put("DATA_DIR", tempDir.resolve(workerId).toString());
        env.put("CORPUS_DIR", tempDir.toString());
        Worker worker = new Worker(WorkerConfig.from(AppConfig.load(WorkerConfig.DEFAULTS, env, new Properties()))).start();
        activeWorkers.add(worker);
        return worker;
    }

    private void assertInvalidIndexConfig(Worker host, Map<String, String> overrides) {
        WorkerContext ctx = buildContext(host, overrides);
        LocalIndexRole role = new LocalIndexRole();
        assertThrows(ConfigException.class, () -> role.start(ctx));
    }

    private void assertInvalidSearchConfig(Worker host, Map<String, String> overrides) {
        WorkerContext ctx = buildContext(host, overrides);
        LocalSearchRole role = new LocalSearchRole();
        assertThrows(ConfigException.class, () -> role.start(ctx));
    }

    private WorkerContext buildContext(Worker host, Map<String, String> overrides) {
        Map<String, String> entries = new HashMap<>();
        entries.put("worker.roles", "index,search");
        entries.put("node.id", "lab-pc-cfg");
        entries.put("worker.id", "w-invalid");
        entries.put("design", "A");
        entries.put("server.bind", "127.0.0.1");
        entries.put("server.port", "0");
        entries.put("advertise.host", "127.0.0.1");
        entries.put("hz.cluster.name", "cfg-a");
        entries.put("hz.port", "6450");
        entries.put("hz.port.count", "5");
        entries.put("hz.members", "127.0.0.1");
        entries.put("hz.join.wait.s", "1");
        entries.put("data.dir", tempDir.resolve("invalid-data").toString());
        entries.putAll(overrides);
        WorkerConfig invalidCfg = WorkerConfig.from(AppConfig.of(entries));
        return new WorkerContext(invalidCfg, host.hazelcast(), host.coordination(), null);
    }
}
