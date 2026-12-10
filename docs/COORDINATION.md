# Coordination and state — Stage 3

Status: **binding contract** between #2 (implemented in `worker/.../coord/`) and #3, #4, #5 (use it). Change it only
through a pull request approved by the affected owners. Replaces the Stage 2 `EVENTS.md`.

## 1. Principles

- All shared state lives in Hazelcast maps embedded in the workers. There is no broker and no
  shared folder.
- Every task is **claimed with a lease**. A worker that dies stops renewing its lease; any other
  worker takes the task over when the lease expires (brief §2.3: find, claim, report, resume).
- Processing is **at least once**. Every step is idempotent, so a repeated step wastes work but
  never corrupts data (same rule as Stage 2, EVENTS.md §4).
- Ordering rule: an `index` task exists **only after** its document is stored with its checksum
  (brief §2.3: "an indexer may receive work only once the corresponding document is ready").

## 2. Cluster membership

- One Hazelcast member per worker (`ClusterNode`), cluster name `hz.cluster.name`.
- Discovery: explicit TCP-IP member list `hz.members`; multicast disabled.
- Member attributes: `node_id`, `worker_id`, `roles`, `http` (`host:port`), so any member can say
  which machine and process owns a partition or ran a task.
- Map settings: `hz.backup.count` synchronous backups for every map (default 1: every entry exists
  on two members; with one worker per machine the backup is on another machine). Set
  `HZ_BACKUP_COUNT=2` on every worker of the cluster to survive two machines lost together (#7).

## 3. Tasks

### 3.1 Map `tasks`

Key: `"<type>:<book_id>"`, e.g. `crawl:1342`, `index:1342`. One task per book and type: requesting
the same book twice is a no-op (`putIfAbsent`).

| Field | Type | Meaning |
|---|---|---|
| `task_id` | string | = key |
| `type` | `crawl` \| `index` | role that executes it |
| `book_id` | long | Gutenberg id |
| `job_id` | string | job that created it (§5) |
| `state` | `PENDING` \| `CLAIMED` \| `DONE` \| `FAILED` | |
| `owner_node`, `owner_worker` | string | set while `CLAIMED`, kept after `DONE`/`FAILED` for the evidence |
| `lease_until_ms` | long | wall-clock deadline of the current claim (epoch ms) |
| `attempt` | int | incremented at every claim; also the **fencing token** |
| `created_at_ms`, `updated_at_ms` | long, epoch ms | shown as ISO 8601 by the admin routes |
| `last_error` | string | reason of the last failure |

### 3.2 State machine

```
PENDING --claim--> CLAIMED --complete(attempt)--> DONE
   ^                  |  \--fail(attempt, permanent)--> FAILED
   |                  |---fail(attempt, transient)----> PENDING (or FAILED after max attempts)
   +--lease expired---+   (reaper)
```

- **claim**: EntryProcessor on the task's partition owner: only if `state == PENDING`; sets
  `CLAIMED`, owner, `attempt + 1`, `lease_until_ms = now + lease`. Atomic: two workers can never
  both win.
- **renew**: EntryProcessor, only if owner and `attempt` match.
- **complete / fail**: EntryProcessor, only if owner and `attempt` match. A worker whose lease
  expired and whose task was re-claimed cannot overwrite the new owner's result.
- **reaper**: every worker, every `reaper.interval` (5 s), on its **local** entries only
  (`localKeySet`), so the work is spread and each entry is checked by its owner: `CLAIMED` with
  `lease_until_ms < now` becomes `PENDING` (or `FAILED` after `max.attempts`), and the line
  `lease expired, requeued` with old owner and attempt is logged.

Defaults (`task.*` keys of `worker.properties`): lease 30 s, renewal every 10 s, 5 attempts,
reaper every 5 s. Every processor receives the current time from its caller and never reads the
clock itself, because Hazelcast runs it again on the backup copy and both runs must agree. Permanent failures
(book not on the source, Gutenberg markers missing — Stage 2 `failed_books` codes) go to `FAILED`
at once.

Clock note: leases compare wall clocks of different machines. Machines must be NTP-synchronised;
skew is measured by `scripts/check-cluster.sh` and must stay well below the lease (target < 1 s).

### 3.3 Finding work

A worker with role `crawl` (or `index`) asks for `PENDING` tasks of its type with a predicate
query (index on `state` and `type`), takes a small batch of keys, and tries to claim them one by
one. Losing a claim race is normal and silent.

## 4. Documents

Map `documents`, key `book_id` (long):

| Field | Meaning |
|---|---|
| `book_id` | |
| `header`, `body` | text exactly as produced by the Stage 2 splitter |
| `header_sha256`, `body_sha256` | hex SHA-256 of the UTF-8 bytes; checked by the indexer and by `reconcile.py` (#9) |
| `crawled_by_node`, `crawled_by_worker`, `stored_at` | evidence |

- The crawler writes the document with `put` (returns after the synchronous backup is written),
  then creates the index task, then completes the crawl task. A crash between these steps leads to
  a re-crawl of the same book: same content, same checksum, `putIfAbsent` on the index task.
- Durability: two copies in memory (owner + backup) **plus** a copy on the local disk of the
  crawling worker (Stage 2 hash layout under `data.dir/datalake/`). A worker that restarts can
  reload its local files. Losing both members at once loses the in-memory copies; this is beyond
  the declared tolerance.

## 5. Jobs (replaces the Stage 2 feeder)

`POST /admin/jobs?manifest=<100|1000|10000|path>&count=N` on any worker creates one `crawl` task per
book (skipping books that already have a crawl task) and answers `201` with `job_id`, `requested`,
`created`, `already_present`. Numbers name `manifest_N.txt` in `corpus.dir`.
`POST /admin/jobs?ids=1342,84` does the same for the listed books (at most 1000), without a
manifest file; the freshness benchmark uses it (docs/BENCHMARK.md §4).

Other internal routes (not exposed by the gateway):

| Route | Answer |
|---|---|
| `GET /admin/jobs/{id}` | the job and its task counts per type and state |
| `GET /admin/tasks/summary` | task counts per type and state, number of documents |
| `GET /admin/tasks/{task_id}` | one task (state, owner, attempt, lease, last error) |
| `GET /admin/documents/{book_id}` | checksums, sizes, who stored it, `checksums_valid` |

## 6. Faults and what survives them

| Fault | Tasks | Documents | Expected behaviour |
|---|---|---|---|
| Worker process killed (1 machine) | backups promoted; claimed tasks requeued after the lease | backups promoted | work continues on the other machine; no loss |
| Machine disconnected | same as above after the Hazelcast heartbeat timeout | same | as above; when it returns it rejoins and receives partitions again |
| Network partition between the lab PCs | each side continues alone (split brain) | each side keeps its own copy | **limit test**: after healing, Hazelcast merges with `LatestUpdateMergePolicy` (most recently updated copy of each entry wins); repeated work possible, checked by `reconcile.py` |
| Both machines lost | — | in-memory copies lost; local disk copies remain | beyond tolerance |

The single-loss guarantees hold only from a **safe** cluster: every partition has its backup in
place (`"safe": true` in `/status`, `PartitionService.isClusterSafe()`). Right after a member joins,
partitions migrate for a few seconds; losing a member during that window can lose the entries of
partitions whose copy was not finished. Fault tests (#7) therefore start only when both workers
report `safe`.

With 2 members (2 PCs) there is no majority, so split-brain protection (quorum) cannot be enabled
without stopping the cluster on any single loss. With 3 or more lab PCs a quorum (majority of
members) can be enabled on the coordination maps, and `hz.backup.count` must be raised to the
number of concurrent losses tested (#7): `export HZ_BACKUP_COUNT=2` before `scripts/deploy.py start`
on every PC (the workers inherit the variable; the value is logged at start-up). The choice is recorded in the report (ARCHITECTURE.md §7).

## 7. Evidence written to the logs

Every task step logs one line with `task_id` in the MDC: `claimed`, `renewed` (debug), `completed`,
`failed`, `lease expired, requeued`. Together with `node_id`/`worker_id` on every line these give
the node-by-task matrix (#9) and the takeover timelines (#7).

## 8. Using it from a role (#3, #4, #5)

```java
// in RoleRunner.start(WorkerContext ctx)
Coordination c = ctx.coordination();
runner = c.startRunner(TaskType.CRAWL, threads, task -> {
    // download + split (Stage 2 code); throw PermanentTaskException("NOT_FOUND", ...) when
    // retrying cannot help; any other exception is retried
    c.storeDocumentAndQueueIndex(Document.of(task.getBookId(), header, body, nodeId, workerId),
                                 task.getJobId());
});
```

`TaskRunner` claims, renews the lease every `task.renew.ms`, reports the result and logs every step
with `task_id`. A handler must be idempotent. Stopping the worker interrupts the handler and gives
its task back at once.
