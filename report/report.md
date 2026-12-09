# Crawling

## 1. Distributed Crawling Architecture and Stage 2 Reuse

In Stage 2, book ingestion ran as standalone processes on a single host, coordinated through an ActiveMQ `ingest.requests` queue, operating-system file locks (`BookClaim`), receipt files (`ReceiptStore`), and one shared `data/` directory. In Stage 3, those single-host assumptions are removed: crawling runs as the configurable `crawl` role inside the unified `worker.jar` deployment unit (`WORKER_ROLES` including `crawl`), with at least one crawler instance deployed on each physical machine. Because the Stage 3 evaluation compares Design A (complete local SQLite index copies) and Design B (distributed in-memory index), the `crawl` role, coordination layer, document store, and input corpus are shared identically across both designs so that all downstream differences isolate index placement and update propagation.

The `crawl` role is implemented in `es.ulpgc.piedata.worker.crawl` as three modular components wired through `RoleFactory`:

- **`CrawlRole`**: manages the role lifecycle inside a worker process, validates configuration at startup (`crawl.source.url`, `crawl.threads`, and `crawl.connect.timeout.ms`), provisions the HTTP client and Stage 2 ingestion components, launches `crawl.threads` parallel task loops (4 by default) through the Hazelcast `Coordination` service, reports local role health and counters on `GET /status`, and exposes cluster-wide crawling telemetry on `GET /admin/crawl/metrics`.
- **`CrawlTaskHandler`**: executes a single claimed `crawl:<book_id>` task end to end—enforcing pre-download deduplication against `DocumentStore`, downloading and splitting raw Project Gutenberg text, verifying UTF-8 SHA-256 checksums, persisting the replicated document, queuing the downstream `index:<book_id>` task, and classifying exceptions into permanent or transient task outcomes.
- **`CrawlMetrics`**: records lock-free per-worker counters and aggregates cluster-wide, per-node throughput and failure breakdowns from the Hazelcast `tasks`, `documents`, and `jobs` maps in structured JSON format.

All text retrieval and normalization logic from Stage 2 is reused unchanged from the `ingestion-service` and `common` modules to preserve byte-level compatibility with Stage 1 and Stage 2 oracles:

1. **HTTP Retrieval (`GutenbergDownloader`)**: fetches `{crawl.source.url}/cache/epub/{book_id}/pg{book_id}.txt`, decodes the payload as UTF-8 with replacement for malformed byte sequences, raises `BookNotFoundException` immediately on HTTP `404` without retrying, and applies bounded exponential backoff (`1 s`, `2 s`, `4 s`) on transient I/O errors or `5xx` responses.
2. **Header/Body Splitting (`BookSplitter`)**: locates the first `*** START OF THE PROJECT GUTENBERG EBOOK` marker and the last `*** END OF THE PROJECT GUTENBERG EBOOK` marker (handling quoted end markers inside a book body), strips any leading UTF-8 BOM, normalizes `\r\n` and `\r` line endings to `\n`, trims trailing horizontal whitespace per line, and collapses runs of three or more newlines. The resulting `header` string is the exact input format expected by Stage 2's `HeaderParser`, and the `body` string is the exact input format expected by `Tokenizer` and `BookIndexer`.
3. **Replicated and Local Document Storage (`Document` and `DocumentStore`)**: wraps the split `header` and `body` together with their hex-encoded UTF-8 SHA-256 digests (`header_sha256`, `body_sha256`) and provenance metadata (`crawled_by_node`, `crawled_by_worker`, `stored_at`). Storing a document writes synchronously to the partitioned Hazelcast `documents` map (`backup-count=1`, ensuring two in-memory copies across distinct machines so every stored book is immediately readable from any other node) and writes a local disk durability copy under `${data.dir}/datalake/` using Stage 2's `HashLayout` and temporary-file `AtomicWriter`.

## 2. Lease-Based Work Claiming, Zero-Duplicate Guarantee, and Failure Handling

Crawl work enters the cluster through `POST /admin/jobs`, which creates one `PENDING` entry per book (`crawl:<book_id>`) in the replicated Hazelcast `tasks` map using `putIfAbsent`, skipping any book that already has a `crawl` task. Every crawler thread runs inside `TaskRunner` and claims work through `TaskStore.claim(TaskType.CRAWL)`:

1. **Atomic Lease Claiming**: `TaskStore.claim` queries `PENDING` crawl keys—preferring keys owned by the local Hazelcast partition first to avoid unnecessary network hops, then falling back to cluster-wide keys—shuffles a batch (`task.claim.batch = 16`) to reduce contention between concurrent crawlers, and executes `TaskProcessors.Claim` as an `EntryProcessor` on each key's partition owner. Because the `EntryProcessor` executes atomically on the partition owner only when `state == PENDING`, two live crawlers can never claim the same book. A successful claim transitions the task to `CLAIMED`, records `owner_node` and `owner_worker`, sets `lease_until_ms = now + task.lease.ms` (`30,000 ms` by default), and increments `attempt` as a fencing token.
2. **Lease Renewal and Reaping**: While `CrawlTaskHandler` executes, `TaskRunner` renews the lease every `task.renew.ms` (`10,000 ms`) via `TaskProcessors.Renew`, which succeeds only if both `owner_worker` and `attempt` still match. Independently, every worker runs a `lease-reaper` every `task.reaper.interval.ms` (`5,000 ms`) over its locally owned partitions (`localKeySet`), using `TaskProcessors.Expire` to return any expired `CLAIMED` task to `PENDING` (or `FAILED` once `attempt >= task.max.attempts`, default `5`). If a crawler is killed mid-run, its unrenewed tasks are automatically reclaimed and completed by surviving or replacement crawlers, while `TaskProcessors.Finish` rejects any stale completion from a fenced-off worker.
3. **Zero-Duplicate Download Guarantee and Ordering Rule**: In steady state, atomic `EntryProcessor` claiming prevents duplicate HTTP requests. To also eliminate duplicate downloads across crash-recovery boundaries—for example, if a worker crashes after writing a document to `documents` but before marking `crawl:<book_id>` as `DONE`—`CrawlTaskHandler` checks `DocumentStore.get(bookId)` and `Document.verify()` before issuing an HTTP request. If a valid document already exists in the cluster, the handler skips the download, calls `Coordination.storeDocumentAndQueueIndex(existingDoc, jobId)` to ensure the local disk copy and `index:<book_id>` task (`putIfAbsent`) exist, and increments `skipped_already_stored`. In all cases, `storeDocumentAndQueueIndex` strictly enforces the Stage 3 ordering rule: the document (with its synchronous backup) is stored first, `index:<book_id>` is created second, and `crawl:<book_id>` is marked `DONE` third.
4. **Permanent Failures vs. Transient Retries**: Exceptions raised during crawling are mapped to two distinct paths matching the Stage 2 `failed_books.txt` contract:
   - **Permanent failures** (`PermanentTaskException`): HTTP `404` (`BookNotFoundException` → `NOT_FOUND`), missing or inverted Gutenberg markers (`MarkersNotFoundException` → `NO_MARKERS`), and non-positive book identifiers (`INVALID_BOOK_ID`) transition `crawl:<book_id>` directly to `FAILED` on the first attempt with `last_error` recording the reason code and message. No document is stored and no `index` task is created.
   - **Transient failures**: network timeouts, `IOException`, HTTP `5xx` responses (after `GutenbergDownloader`'s internal `1 s / 2 s / 4 s` backoff), or transient Hazelcast partition-migration errors bubble up to `TaskRunner`, which transitions the task back to `PENDING` (`RETRY`) up to `task.max.attempts` (`5`), after which it becomes `FAILED`. On clean worker shutdown (`InterruptedException`), `TaskRunner` releases the task back to `PENDING` immediately rather than waiting for lease expiry.

## 3. Supporting `nginx` Corpus Mirror, Throughput Metric, and Validation

### 3.1 Supporting Local HTTP Mirror (`nginx`)

To ensure every run and both compared designs ingest the exact same input corpus without external network variability or rate limits, a static `nginx` HTTP mirror is deployed on Machine 1 (`deploy/mirror/nginx.conf.template`, managed by `scripts/mirror.sh`). The mirror listens on port `8081` (configurable via `MIRROR_PORT`) and serves `/cache/epub/<id>/pg<id>.txt` from the local Stage 1 Gutenberg mirror (`MIRROR_ROOT`, Tier 1000 from `spec/corpus/manifest_1000.txt`) using `sendfile on`, exposes `/health`, and records every request in JSON Lines format (`logs/access.jsonl`). Both physical machines point `CRAWL_SOURCE_URL` to Machine 1's mirror URL. Consistent with the Stage 3 architecture contract, this `nginx` mirror is declared as **supporting infrastructure** rather than an application worker. `scripts/mirror.sh status` inspects `logs/access.jsonl` to independently verify `duplicate_200_books: 0` across all crawlers.

### 3.2 Throughput Metric and Explicit Completion Point

In accordance with brief §4.2, crawling throughput is reported as **successfully stored documents per second**, measured per node and across the cluster against an **explicit completion point**. For a job `J`, `CrawlMetrics` defines completion as the exact state where `total_tasks > 0`, `pending_tasks == 0`, and `claimed_tasks == 0` (every `crawl` task has reached a terminal `DONE` or `FAILED` state). Using timestamps from the replicated `jobs`, `tasks`, and `documents` maps, `CrawlMetrics` computes:

- `cluster_docs_per_second`: `stored_documents / (elapsed_ms / 1000.0)` over `[window_start_ms, completed_at_ms]`, where `completed_at_ms` is the maximum `updated_at_ms` among terminal `crawl` tasks.
- `per_node.<node_id>.docs_per_second` and `node_window_docs_per_second`: each node's stored document count (`crawled_by_node`) over the cluster job window and over the node's own completion window, alongside `header_bytes`, `body_bytes`, `done_tasks`, `failed_tasks`, and `retried_tasks`.

These metrics are exposed live via `GET /admin/crawl/metrics` (with optional `?job_id=...`) and exported as pretty-printed JSON (`writeClusterReportJson`) for downstream plotting.

### 3.3 Functional, Golden, and Fault-Tolerance Verification

All 185 tests across the multi-module Maven suite (`mvn -o test`) pass, including 7 dedicated crawling tests in `CrawlTaskHandlerTest` (4 tests) and `CrawlClusterTest` (3 tests):

- **20 Golden Books Byte-Identical Verification**: two crawler workers (`node-andrea` and `node-ivan`, 2 threads each) ingested `spec/golden/manifest_20.txt` from a local HTTP mirror in `385 ms` (`51.95 docs/s` cluster throughput; `node-andrea`: 12 books / `31.17 docs/s`, `node-ivan`: 8 books / `20.78 docs/s`) with **20 total HTTP requests and 0 duplicate downloads**. Every stored document was readable from the remote node via Hazelcast and `/admin/documents/{book_id}`, matched the Stage 2 `spec/golden/headers/` and `spec/golden/bodies/` SHA-256 checksums byte-for-byte, and produced the exact Stage 1/2 canonical index export SHA-256 (`b36095ef3966ccd1b5f273f914859aa83ff82e2499f695a422e364e8ecf0fc94` in `spec/golden/expected.sha256`) when indexed with `BookIndexer` and `HeaderParser`.
- **Mid-Run Crash and Replacement**: during a 24-book crawl across two workers, `wa-crash` was terminated abruptly (`hazelcast().getLifecycleService().terminate()`) while in-flight downloads were active, and `wa-replacement` joined the cluster. All 24 books reached `DONE` with `verified_documents == 24`, zero lost books, and `requestCount == 1` on every pre-crash stored book.
- **Permanent and Transient Failures**: in a mixed 4-book job, a missing book (`2002`) and a markerless book (`2003`) failed on attempt 1 with `NOT_FOUND` and `NO_MARKERS` (no `index` task created), while a book returning transient HTTP `503` errors (`2004`) succeeded on task attempt 2.

*(Two-machine physical Tier 1000 throughput and failover measurements collected on the two laptops via `scripts/mirror.sh` and `GET /admin/crawl/metrics` will be recorded here once the physical cluster run is executed.)*


# Design A — Complete Local Index Copies

## 1. Index Placement and Batched Delta Publication

### 1.1 Local SQLite Index Placement

In Design A, every worker running the `search` role maintains a complete, self-contained copy of the positional inverted index on its own local disk at `${data.dir}/datamarts/datamart.db`, reusing the Stage 2 `Datamart` SQLite schema (`books`, `terms`, `postings` `WITHOUT ROWID`, filter indexes on `language`, `release_year`, and `author`, and `schema_info`) in Write-Ahead Logging (`WAL`) mode. Copies are never shared across processes or over the laboratory network: deploying $R$ search workers across the laboratory PCs produces $R$ full data replicas and $R$ independent service replicas. Because `SearchService` and `SearchCatalog` open read-only connections (`mode=ro`, `PRAGMA query_only = ON`) directly against the local SQLite file, query execution performs zero network calls, zero cross-node serialization, and continues unaffected even if other cluster members or indexers are slow or temporarily unavailable.

### 1.2 Batched Indexing and Versioned Delta Publication

Unlike Stage 2—where a single `IndexingService` wrote directly to one shared SQLite file—Design A decouples tokenization from local SQLite storage through versioned **deltas** coordinated in Hazelcast (`es.ulpgc.piedata.worker.designa`: `LocalIndexRole`, `IndexDelta`, and `DesignACoordinator`):

1. **Batch Claiming with Lease Renewal**: Each worker configured with the `index` role runs `index.threads` parallel batch loops. When a loop claims an initial `PENDING` `index:<book_id>` task via `TaskStore.claim`, it immediately registers the claim on a background lease-renewal scheduler (`task.renew.ms = 10 s` against a `30 s` lease) and greedily claims additional `PENDING` tasks up to `index.a.batch.size` (16 by default). If fewer than `batch_size` tasks are immediately available, it waits once for `index.a.batch.wait.ms` (`25 ms`) to coalesce concurrent completions without adding noticeable latency to single-book updates.
2. **Document Verification and Stage 2 Tokenization**: For each task in the batch, `LocalIndexRole` retrieves the replicated `Document` from `DocumentStore` and verifies its UTF-8 SHA-256 digests (`Document.verify()`). A corrupted document fails immediately on attempt 1 with `PermanentTaskException("CHECKSUM_MISMATCH", ...)` without aborting valid sibling books in the same batch; a transiently missing document during partition migration is returned to `PENDING` for retry. Valid documents are converted into `IndexedBook` instances using Stage 2's `BookIndexer` (`HeaderParser` + `Tokenizer`).
3. **Atomic Version Assignment and Ordered Publication**: Once a non-empty batch of `IndexedBook`s is built, `DesignACoordinator.publishDelta` executes the deterministic `BumpPublishedVersion` `EntryProcessor` on key `"published"` of the replicated `index.manifest` map (`backup-count=1`) to obtain a strictly monotonic global index version $v \in \{1, 2, \dots\}$. It then writes the `IndexDelta` (containing version $v$, the serialized books and posting lists, `published_by_node`, `published_by_worker`, and timestamp) synchronously to `index.deltas` under key $v$ (`backup-count=1`). Only after both the primary and backup copies of `index.deltas[v]` are committed does `LocalIndexRole` mark the batch's `index:<book_id>` tasks `DONE` via `TaskStore.completeTask` (or returns them to `PENDING` if delta publication fails). If an indexer crashes after storing `index.deltas[v]` but before completing its tasks, the expired tasks are later re-indexed into a higher delta $v' > v$; because `Datamart.writeAll` deletes a book's prior postings and decrements affected `df` counts before inserting the new rows, re-applying the same book in a later delta is strictly idempotent.

## 2. Sync Thread, Atomic Visibility Rule, Readiness Lag, and Telemetry

### 2.1 Delta Synchronization and Single-Transaction Commit

Each search worker runs a dedicated background synchronization thread (`LocalSearchRole` paired with `LocalDatamartStore`). To minimize propagation delay during single-book freshness probes while keeping idle overhead negligible, the sync thread subscribes to a Hazelcast entry listener on `index.manifest["published"]`—waking immediately whenever a new delta version is published—backed by a periodic fallback poll (`index.a.sync.ms = 200 ms`).

Whenever the local version $v_{\text{local}}$ trails the published version $v_{\text{published}}$, the sync thread fetches and applies sequential deltas $v = v_{\text{local}} + 1, \dots, v_{\text{published}}$ in strict version order. Each delta is applied through `Datamart.writeAll(books, version)` inside **one SQLite `BEGIN IMMEDIATE ... COMMIT` transaction**:

1. Previous postings and `df` contributions of any re-indexed book in the batch are removed;
2. Metadata rows are upserted into `books`, all postings of the batch are sorted in `(term, book_id)` UTF-8 B-tree key order and batch-inserted into `postings`, and `terms.df` is incremented once per distinct term;
3. `INSERT OR REPLACE INTO schema_info (key, value) VALUES ('applied_version', v)` records the new local version inside the **same transaction**.

If an error or process crash interrupts delta application, SQLite rolls back both the index rows and `applied_version` atomically. Conversely, when a search worker restarts over an existing `data.dir`, `LocalDatamartStore.open` reads `schema_info['applied_version']` on startup and resumes directly from its committed version without re-applying earlier deltas.

### 2.2 Visibility Rule, Readiness (`/health/ready`), and Per-Node Telemetry

In Design A, **an update becomes visible on a search worker at the exact instant that worker commits the delta's SQLite transaction**. Every incoming query (`GET /search`, `GET /search/filters`, `GET /books/{book_id}`) executes inside a single read-only WAL transaction (`SearchDatabase.read`), guaranteeing snapshot isolation—a query sees either all books of a delta or none of them, never a partially indexed book—and returns the observed local version in the `X-Index-Version` HTTP header.

Readiness on `GET /health/ready` enforces the bounded-lag rule required by Consul and the gateway (`index.max.lag = 1` by default):

- If $v_{\text{published}} = 0$ (empty cluster before any book is indexed), the search worker reports `200 READY`.
- Once $v_{\text{published}} > 0$, the worker reports `200 READY` if and only if it is not currently installing a bootstrap snapshot, $v_{\text{local}} > 0$, and
  $$v_{\text{local}} \ge \max(1,\; v_{\text{published}} - \text{index.max.lag}).$$

Requiring $v_{\text{local}} > 0$ whenever $v_{\text{published}} > 0$ prevents a newly started, empty search worker from receiving live traffic before bootstrapping even when `index.max.lag >= 1`, while allowing a small non-zero lag once bootstrapped avoids transient `503` routing flaps across search replicas each time an indexer publishes a delta.

Each search node exposes its live local index state both on `GET /status` (`role_status.search.index`), on `GET /internal/index/stats`, and in the cluster-wide `index.applied` Hazelcast map: `local_version`, `published_version`, `lag`, `max_lag`, `last_apply_ms`, `total_apply_ms`, `avg_apply_ms`, `deltas_applied`, `snapshots_installed`, on-disk footprint `disk_bytes` / `disk_size_mb` (summing `datamart.db`, `datamart.db-wal`, and `datamart.db-shm`), and row counts (`books_indexed`, `terms`, `postings`).

## 3. Delta Compaction, Peer Snapshot Bootstrap, Costs, and Verification

### 3.1 Live-Member-Aware Delta Compaction

Holding every historical `IndexDelta` in Hazelcast RAM indefinitely would negate Design A's memory advantage. After applying a delta (or snapshot), each search worker publishes its `WorkerIndexState` (worker and node identity, bound HTTP address, `local_version`, `last_apply_ms`, `disk_bytes`, and `ready` flag) to `index.applied` and invokes `DesignACoordinator.compactAppliedDeltas()`:

1. Stale entries in `index.applied` whose `worker_id` is no longer present in `HazelcastInstance.getCluster().getMembers()` are pruned first, ensuring a crashed or stopped search worker never blocks compaction indefinitely.
2. Compaction inspects all currently live cluster members carrying the `search` role. If no live search member exists, or if any live search member is still at `local_version == 0` (bootstrapping), no deltas are deleted.
3. Otherwise, let $v_{\min} = \min_{w \in \text{live search}} \text{applied}(w)$. `DesignACoordinator` monotonically advances `"compacted"` in `index.manifest` to $v_{\min}$ via the `AdvanceWatermark` `EntryProcessor` and deletes every entry $v \le v_{\min}$ from `index.deltas`.

Because `"compacted"` is advanced before `index.deltas.delete(v)` and a newly joined search member immediately registers `local_version = 0` in the cluster, two invariants hold: a search worker never confuses an in-flight publication ($v > v_{\text{compacted}}$) with a compacted delta ($v \le v_{\text{compacted}}$), and new deltas published while a joining node downloads a snapshot at $V_{\text{snap}}$ are retained in `index.deltas` until the joining node finishes catching up.

### 3.2 Automatic Peer Snapshot Bootstrap (`GET /internal/index/snapshot`)

When a new search node joins—or a stopped node restarts with an empty or stale disk copy where `next_version = local_version + 1 <= compacted_version` and `index.deltas[next_version]` has already been compacted—it recovers automatically without manual file copies:

1. **Consistent WAL-Safe Snapshot Generation**: Candidate peers in `index.applied` are filtered to live members with `applied_version >= next_version` and ordered by `ready` status and highest `applied_version`. Calling `GET /internal/index/snapshot` on the chosen peer invokes `Datamart.snapshotTo`, which runs SQLite `VACUUM INTO` into a staging file and streams it back with `X-Index-Version: V_snap`. Unlike copying a raw WAL-mode `datamart.db` file from disk, `VACUUM INTO` produces a single, self-contained, transactionally consistent SQLite database containing `schema_info['applied_version'] = V_snap` without blocking concurrent readers.
2. **Pre-Swap Verification and Atomic Replacement**: On the bootstrapping node, `LocalDatamartStore.installSnapshot` opens the downloaded temporary file in read-only mode **before** touching the live database, verifying `PRAGMA quick_check = "ok"` and confirming that `schema_info['applied_version']` matches `X-Index-Version`. Only after verification passes does it acquire an exclusive `ReentrantReadWriteLock` write lock, close the local writer connection, delete any stale `datamart.db-wal` and `datamart.db-shm` files, atomically replace `datamart.db`, and reopen `Datamart` at version $V_{\text{snap}}$.
3. **Delta Catch-Up to Readiness**: Immediately after installing snapshot $V_{\text{snap}}$, the sync loop applies any remaining deltas $V_{\text{snap}} + 1, \dots, v_{\text{published}}$ from `index.deltas`, reports its updated state to `index.applied`, triggers compaction, and transitions `/health/ready` to `200 READY`.

### 3.3 Architectural Trade-Offs and Costs of Design A

Compared with Design B's partitioned in-memory index, Design A makes a deliberate trade-off between **query-path locality** and **replication/propagation overhead**:

- **Query-Path Advantages**: Every search worker holds the complete index locally. Queries require zero network hops, zero remote `EntryProcessor` calls or posting-list transfers, and remain insulated from peer GC pauses, network jitter, or Hazelcast partition migrations. Storing postings in disk-backed SQLite B-trees (cached by SQLite's page cache and the OS page cache) also keeps JVM heap usage small and predictable as the corpus grows.
- **Storage, Write, Freshness, and Recovery Costs**:
  1. **$R$-Fold Disk and Write Amplification**: Storing a full copy on each of $R$ search workers consumes $O(R \cdot |I|)$ disk space, and every published delta must be independently written and B-tree-indexed by all $R$ search workers.
  2. **Publication-to-Visibility Freshness Delay**: A newly indexed book is not searchable until a batch delta is published to Hazelcast and committed by each search worker's local SQLite transaction (`last_apply_ms`), introducing a brief propagation lag governed by `index.a.batch.wait.ms` and `index.max.lag`.
  3. **Snapshot Bootstrap Cost**: Bringing up a new or replacement search worker transfers the full SQLite snapshot over HTTP (`VACUUM INTO` + network stream + atomic swap) plus trailing deltas, so recovery time grows linearly with total index size $|I|$.

### 3.4 Functional and Equivalence Verification

All 197 tests across the Maven reactor pass (`mvn -o test`), including 6 dedicated Design A tests in `LocalDatamartStoreTest` (3 tests) and `DesignAClusterTest` (3 tests):

- **Golden 20 Equivalence Across Multiple Nodes**: Indexing the 20 golden books in batches (`batch_size = 5`) across `lab-pc-01` and `lab-pc-02` published multiple versioned deltas, synchronized both local SQLite copies, compacted `index.deltas` down to `0` buffered entries, produced the exact Stage 1/2 canonical export SHA-256 (`b36095ef3966ccd1b5f273f914859aa83ff82e2499f695a422e364e8ecf0fc94`) via `GET /internal/index/export` on both nodes, and returned byte-identical JSON responses and bit-identical TF-IDF scores to the Stage 2 SQLite oracle across `spec/queries` (`single`, `and2`, `and3`, `absent`, stop-word queries, and `author`/`language`/`year`/pagination filters).
- **Compaction and Automatic Snapshot + Delta Recovery**: After compacting early deltas and stopping `lab-pc-02` (verifying that departed workers are pruned so `lab-pc-01` continues compacting new deltas), both a brand-new third node (`lab-pc-03`, empty `data.dir`) and a restarted `lab-pc-02` (stale disk copy) automatically downloaded `GET /internal/index/snapshot`, applied concurrent trailing deltas, became `200 READY`, and matched `expected.sha256` and all query answers with zero manual file copies.
- **Readiness Lag and Fault Isolation**: Verified `200`/`503` transitions across `index.max.lag` boundaries (including `503` on an unbootstrapped `local_version = 0` node when `published = 1, max_lag = 1`), corrupted-snapshot rejection without harming a live datamart, duplicate-book delta idempotency (`inconsistentTerms() == 0`), and `CHECKSUM_MISMATCH` permanent failure isolation.

*(Official Tier 1000 query equivalence, freshness, latency, throughput, and disk-size figures from the laboratory PCs will be recorded via `scripts/bench-compare.sh` during the laboratory benchmark session.)*
