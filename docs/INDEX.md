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

### 3.1 Placement

| Map | Key | Value | Notes |
|---|---|---|---|
| `index.postings` | term | `book_id → (tf, positions)` | partitioned by term, `backup-count=1` |
| `index.books` | `book_id` | metadata (Stage 2 `books` row), list of its terms, `visible` | partitioned by book |
| `index.manifest` | `published` | number of visible books `N`, index version | single entry |

Which member owns each partition and backup is exposed by `GET /internal/index/partitions`
(`PartitionService`) and logged when members join or leave.

### 3.2 Updates and visibility rule

1. Remove the book's old postings (terms listed in its `index.books` entry), if re-indexing.
2. Merge the new postings, one EntryProcessor per term, executed on the term's owner (no
   read-modify-write races between indexers).
3. Set `visible = true` in `index.books` and increment `N` and the version in `index.manifest`
   (EntryProcessor, only when `visible` changes from false to true).

**A book is visible to search when its `visible` flag is true.** Searches ignore postings of
invisible books, so a query never sees half a book, and `df` is computed at query time from the
postings of visible books (no separate counter to keep consistent).

### 3.3 Query

- Default path: `getAll(query terms)` on `index.postings`, filter by visible books, score locally.
- Distributed path (brief §3.2 evidence): one task per term sent with
  `IExecutorService.submitToKeyOwner` to the member that owns the term; it returns partial
  scores; the search worker merges them. Every task logs task id, executing member and result size.

### 3.4 Readiness

`/health/ready` is 200 only if the member is in the cluster, `PartitionService.isClusterSafe()` is
true (no partition is migrating) and the manifest has been read.

## 4. What #8 compares

| Measure (brief §4.2) | Design A | Design B |
|---|---|---|
| Index freshness | delta publication + apply on every ready search worker | time to `visible = true` |
| Memory / disk | one full copy per search worker | partitions + 1 backup, in RAM |
| Query latency | local SQLite | remote `getAll` or executor |
| Recovery | new copy = snapshot + deltas | partition migration (rebalancing) |
