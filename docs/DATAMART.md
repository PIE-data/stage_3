# Datamart contract — Stage 2

Status: **binding contract** between `indexing-service` (the only writer) and `search-service`
(read-only). Based on the Stage 1 schema ([SPEC §5.3, §6.3](https://github.com/PIE-data/stage_1/blob/main/docs/SPEC.md)),
merged into one file so that a book's metadata and postings are published in the same transaction.

## 1. File and connection settings

- Path: `${data.dir}/datamarts/datamart.db`, driver `org.xerial:sqlite-jdbc`.
- Writer connections (Indexing), set on every connection:

```sql
PRAGMA journal_mode = WAL;        -- readers never block the writer and vice versa
PRAGMA synchronous  = NORMAL;     -- durable at checkpoint; acceptable for a rebuildable index
PRAGMA busy_timeout = 30000;      -- wait up to 30 s for another writer instead of failing
PRAGMA foreign_keys = ON;
PRAGMA cache_size   = -262144;     -- 256 MiB page cache (datamart.cache-mb); the 2 MiB default thrashes
```

- Reader connections (Search): open with `jdbc:sqlite:file:<path>?mode=ro` and
  `PRAGMA query_only = ON`. Search **never** writes and never creates the file; if the file does
  not exist yet, every search returns `200` with no results and `/status` reports
  `"datamart": "empty"`.

## 2. Schema

```sql
CREATE TABLE IF NOT EXISTS books (
    book_id      INTEGER PRIMARY KEY,
    title        TEXT    NOT NULL,          -- "Unknown" when missing (SPEC §5.2)
    author       TEXT,                      -- verbatim, life-span suffix stripped (SPEC §5.2)
    language     TEXT,                      -- ISO 639-1 via spec/language_map.txt, else lowercased raw
    release_date TEXT,                      -- YYYY-MM-DD of the Gutenberg release, or NULL
    release_year INTEGER,                   -- year of release_date, or NULL  (used by the year filter)
    header_path  TEXT    NOT NULL,          -- relative to data.dir
    body_path    TEXT    NOT NULL,
    body_bytes   INTEGER NOT NULL,
    sha256       TEXT    NOT NULL,          -- of the body file
    n_tokens     INTEGER NOT NULL,          -- kept tokens (document length, for ranking)
    ingested_at  TEXT    NOT NULL,          -- copied from the ingestion receipt
    indexed_at   TEXT    NOT NULL           -- UTC ISO 8601, whole seconds
);
CREATE INDEX IF NOT EXISTS idx_books_language ON books(language);
CREATE INDEX IF NOT EXISTS idx_books_year     ON books(release_year);
CREATE INDEX IF NOT EXISTS idx_books_author   ON books(author);

CREATE TABLE IF NOT EXISTS terms (
    term TEXT    PRIMARY KEY,
    df   INTEGER NOT NULL                   -- number of books containing the term
);

CREATE TABLE IF NOT EXISTS postings (
    term      TEXT    NOT NULL,
    book_id   INTEGER NOT NULL REFERENCES books(book_id),
    tf        INTEGER NOT NULL,             -- occurrences of term in the book
    positions TEXT    NOT NULL,             -- comma-separated, ascending token positions
    PRIMARY KEY (term, book_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_postings_book ON postings(book_id);

CREATE TABLE IF NOT EXISTS schema_info (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
-- INSERT OR REPLACE INTO schema_info VALUES ('schema_version', '1');
```

Differences from Stage 1, all additive: one file instead of two; `release_year`, `n_tokens` and
`indexed_at` added; positions always stored; `schema_info` added. The canonical export
(SPEC §7) can still be produced from `terms` + `postings`, so the Stage 1 hash remains the
correctness oracle for the 20 golden books.

**About `year`**: Gutenberg headers carry only the *release date of the e-book*, not the year the
work was first published. `release_year` is therefore the Gutenberg release year (e.g. 1998 for
*Pride and Prejudice*). This limitation is stated in the API documentation and in the report.

## 3. Writing a book (Indexing)

One book = one transaction. The transaction may contain several books when Indexing batches
messages, but a book is never split across transactions.

```
BEGIN IMMEDIATE;                                   -- take the write lock now (waits busy_timeout)
-- 1. remove the previous version, if any (re-indexing must not duplicate)
UPDATE terms SET df = df - 1
  WHERE term IN (SELECT term FROM postings WHERE book_id = :id);
DELETE FROM terms WHERE df <= 0
  AND term IN (SELECT term FROM postings WHERE book_id = :id);   -- only this book's terms: no full scan
DELETE FROM postings WHERE book_id = :id;
-- 2. metadata
INSERT OR REPLACE INTO books (...) VALUES (...);
-- 3. postings, in term order
INSERT INTO postings (term, book_id, tf, positions) VALUES (...);   -- one row per distinct term
INSERT INTO terms (term, df) VALUES (:term, 1)
  ON CONFLICT(term) DO UPDATE SET df = df + 1;                       -- one per distinct term
COMMIT;
```

- Implemented by `common/.../datamart/Datamart.java`; the schema is `common/src/main/resources/datamart/schema.sql`.
- `df` is maintained **incrementally** (+1/−1 per book), never recomputed with `COUNT(*)`:
  recounting per book is quadratic in the corpus size (Stage 1 lesson, SPEC §6.3).
- The `books.indexed` message is published only **after** `COMMIT` returns (Stage 2 EVENTS.md §5; in Stage 3 the equivalent rules are in COORDINATION.md and INDEX.md).
- **Batches** (`Datamart.writeAll`, `IndexingService.updateAll`, used by the broker consumer):
  several books in one transaction. The previous versions are removed first, then the postings of
  the whole batch are inserted in `(term, book_id)` order (the table's key order) and each term's
  `df` is updated once with `INSERT ... ON CONFLICT(term) DO UPDATE SET df = df + excluded.df`.
  Per book this costs about half of one transaction per book.
- `POST /index/rebuild` replaces the whole content **in one transaction**: readers keep seeing the
  previous index until the commit, and a failed rebuild changes nothing. Fast path: the three
  tables are dropped and recreated (no row-by-row deletes), books are written in chunks of 32 with
  sorted postings, `df` is counted in memory and inserted once per term, and the secondary indexes
  are created at the end. The file is never replaced, because swapping a SQLite file in WAL mode
  while other processes have it open would pair the new file with the old `-wal` file and corrupt
  it. Other writers wait during the rebuild (up to `busy_timeout`, then their message is
  redelivered).

## 4. Reading (Search)

Each HTTP request opens one **read-only** connection (`mode=ro`, `PRAGMA query_only = ON`,
`busy_timeout` 30000) and uses **one read transaction**, so `total` and the returned page come from
the same snapshot. Query terms are normalized with the Stage 1 tokenizer (SPEC §1.1) and
de-duplicated; `q` with several terms means AND. No terms after normalization, a missing datamart
file or an empty datamart give `total` 0 (HTTP 200).

1. `N = SELECT COUNT(*) FROM books` (0 → no results).
2. One query reads the postings of the query terms, with the filters that are plain equalities:

```sql
SELECT b.book_id, b.title, b.author, b.language, b.release_year,
       p.term, p.tf, t.df
FROM postings p
JOIN books b ON b.book_id = p.book_id
JOIN terms t ON t.term = p.term
WHERE p.term IN (:t1, :t2, ...)
  AND b.language = :language        -- only if the filter is given
  AND b.release_year = :year        -- only if the filter is given
ORDER BY b.book_id, p.term;
```

3. In Java, over those rows:
   - **author filter:** the book's author contains the filter as a literal substring, ignoring
     case (`toLowerCase(Locale.ROOT)`, so accented letters too). It is not done with SQL `LIKE`,
     which ignores case only for ASCII letters and treats `%` and `_` typed by the user as
     wildcards;
   - **AND:** a book matches only if it has a row for every query term (k = number of distinct
     terms);
   - **score**, summed in the fixed row order above so that it is reproducible:

```
score(book) = Σ over query terms t of  tf(t, book) · ln(N / df(t))
order: score DESC, book_id ASC
```

`total` = number of matching books; the page is the slice `[offset, offset + limit)` of that order.

Costs to keep in mind (measured in `docs/INTEGRATION_RESULTS.md`): every request opens a new
connection, so it starts with an empty SQLite page cache and relies on the operating system's file
cache; with an author filter the postings of books by other authors are read and then discarded.
A connection pool and pushing the author filter into SQL are possible improvements; they were not
needed at the measured load (about 1 ms mean latency with one client, CPU-bound at higher load).

## 5. Concurrency summary

| Situation | What happens |
|---|---|
| Two Indexing threads or replicas write | The second waits on `BEGIN IMMEDIATE` up to 30 s, then retries via message redelivery. |
| Search reads while Indexing writes | WAL: Search sees the last committed snapshot, never a half-written book. |
| Same book indexed twice (duplicate message) | Step 1 removes the old rows: the result is identical. |
| Indexing crashes mid-transaction | SQLite rolls back; the message was not acknowledged and is redelivered. |
