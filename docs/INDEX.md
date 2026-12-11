# Index placement and visibility — Stage 3

Status: **binding contract** for #4 (design A), #5 (design B) and #8 (comparison). Change it only
through a pull request approved by the affected owners.

## 1. Common to both designs

- Input: documents from the `documents` map (COORDINATION.md §4). Tokenizer, header parser and
  postings exactly as in Stage 2 (`BookIndexer`, SPEC §3, §5.2, §6.3).
- Ranking: Stage 2 TF-IDF `tf · ln(N / df)`, order by score descending then `book_id`; same query
  semantics (AND of terms, filters author/language/year, offset/limit). Code reused from
  `search-service`.
- **Equivalence before speed** (brief §4.1): for the same set of visible books, A and B return the
  same results for `spec/queries`; the canonical export of design A equals the Stage 2
  `expected.sha256` on the 20 golden books.
- Every search response reports the index state it used (`index_version`) so a test can check
  that a result belongs to a published state.

## 2. Design A — complete local index copies

### 2.1 Placement

Each worker with role `search` owns a complete SQLite datamart at
`${data.dir}/datamart/datamart.db` (schema: [DATAMART.md](DATAMART.md)). Copies are not shared:
two search workers = two copies (data replicas) and two processes that can answer (service
replicas).

### 2.2 Publication

- An indexer processes a batch of `index` tasks, builds the `IndexedBook`s and publishes a
  **delta**: map `index.deltas`, key = version (long), value = the books of the batch with their
  postings, the indexer's `node_id`/`worker_id` and time.
- Versions are assigned atomically by an EntryProcessor on the single entry `published` of map
  `index.manifest` (`published_version + 1`), then the delta is stored, then the batch's tasks are
  completed. A crash before completion re-publishes the same books in a later delta: applying a
  book twice replaces its rows (DATAMART.md §3), so the result is identical.

### 2.3 Applying and visibility rule

- Each search worker runs a sync thread: it applies deltas in version order, one SQLite
  transaction per delta, and stores `applied_version` in the same transaction.
- **An update is visible on a worker when that worker has committed the delta.** A query runs in
  one read transaction, so it sees a book completely or not at all.
- Readiness: `/health/ready` is 200 only if `applied_version ≥ published_version − index.max.lag`.
  A lag of 0 would make every search worker briefly not ready after each delta during indexing
  (routing flaps), so #4 chooses a small default and #8 reports its effect on freshness.

### 2.4 Compaction and new copies

- A delta is deleted when every search worker reports an `applied_version` ≥ its version
  (versions per worker in map `index.applied`).
- A new or restarted search worker with an empty or old copy downloads a snapshot of the datamart
  from a ready peer (`GET /internal/index/snapshot`, internal route), then applies the remaining
  deltas. No manual file copies (brief §2.3).

## 3. Design B — distributed in-memory index

Implemented in `worker/.../designb/` (#5): `DistributedIndex`, `DistributedSearch`,
`DistributedIndexRole`, `DistributedSearchRole`.

### 3.1 Placement

| Structure | Key | Value | Placement |
|---|---|---|---|
| `index.postings` (IMap, OBJECT format) | term | `book_id → positions` (tf = number of positions) | partitioned by term over all members, `hz.backup.count` backups (default 1) |
| `index.bookterms` (IMap) | `book_id` | the book's terms | partitioned by book, `hz.backup.count` backups; used to remove old postings on re-index |
| `index.visible` (ReplicatedMap) | `book_id` | metadata (Stage 2 `books` row), who indexed it | **full copy on every member** (small: about 200 bytes per book) |
| `index.manifest` (IMap) | `version` | index version, +1 at every publication | `hz.backup.count` backups |

The postings — the large part — are partitioned; only the list of visible books is replicated, so
every search reads `N`, visibility and the filter fields locally.

Which member owns how many partitions, and how many terms this member owns and backs up, is shown
by `GET /internal/index/partitions` (`?term=x` adds the owner of `x`); members joining or leaving
are logged by `ClusterNode`.

### 3.2 Updates and visibility rule

Publication of one book (`DistributedIndex.publish`, idempotent):

1. remove the book from `index.visible` (hidden while it changes);
2. remove its previous postings, if any (terms from `index.bookterms`);
3. store its new terms in `index.bookterms`, then merge its postings: the terms are grouped by
   partition and one EntryProcessor per partition runs on the owner (and its backup), so indexers
   never race on a term;
4. put the book in `index.visible` and increment `version`.

**A book is visible to search exactly when it has an entry in `index.visible`.** Searches ignore
postings of books that are not there, and `N` and `df` are counted over visible books only, so a
query never sees half a book. A crash between steps leaves the book hidden; the retried index task
publishes it again.

### 3.3 Query

Same semantics and same scores as Stage 2 (`DistributedSearch`; terms summed in UTF-8 order, the
SQLite order, so the doubles are identical). Two ways to obtain the term frequencies, chosen by
`search.b.mode`:

- `owners` (default, distributed computation): a read-only EntryProcessor runs on the member that
  owns each query term and returns only `book_id → tf`; positions never travel.
- `local`: `getAll` copies the postings to the search worker, which computes tf itself.

Every search logs the result count, the index version used and the owner of each query term, and
returns the version in the `X-Index-Version` header.

### 3.4 Readiness

The search role of design B is ready as soon as its Hazelcast member is running
(`hz.getLifecycleService().isRunning()`); it does **not** gate `/health/ready` on
`PartitionService.isClusterSafe()`.

- **Why:** `isClusterSafe()` is a cluster-wide state that turns `false` on every member during
  partition migration (for example, when a killed worker rejoins). Gating readiness on it causes
  Consul to mark every backend critical at the same time and Consul Template to render an empty
  gateway upstream (`503` for the entire 3–4 s migration window).
- **Why searching during migration is safe:** `IMap` reads (`index.postings`, `index.manifest`)
  always route to the current partition owner and ownership transfer is atomic (Hazelcast retries
  reads transparently if a partition is migrating); `index.visible` is configured with synchronous
  fill-up (`asyncFillup=false`) so a newly joined member loads the full visible-book table before
  serving queries; and a book becomes visible only after full indexing (`index.visible`), so a
  search during migration cannot return a partial answer.
- **Observability:** partition-migration and backup state remain exposed in `/status`
  (`cluster.safe`) and `/internal/index/partitions` (`cluster_safe`) for healthy-baseline checks
  before fault tests (COORDINATION.md §6).

### 3.5 Verification (tests)

`DesignBClusterTest`: on a two-member cluster the canonical export of the 20 golden books equals
`spec/golden/expected.sha256`, every query of the Stage 1 query sets and of a set of filtered
queries returns exactly the Stage 2 SQLite JSON in both modes, re-indexing a book changes nothing,
the whole index survives the crash of one member, and continuous HTTP searches (and `/health/ready`
probes) against the golden index while a third member joins and triggers partition migration return
0 errors, 0 `NOT_READY` responses, and 0 answers differing from Stage 2.

## 4. What #8 compares

| Measure (brief §4.2) | Design A | Design B |
|---|---|---|
| Index freshness | delta publication + apply on every ready search worker | time until the book is in `index.visible` on every member |
| Memory / disk | one full copy per search worker | partitions + 1 backup, in RAM; visible list on every member |
| Query latency | local SQLite | remote work per query term (`owners`) or copy of postings (`local`) |
| Recovery | new copy = snapshot + deltas | partition migration (rebalancing) |
