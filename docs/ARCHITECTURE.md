# Architecture — Stage 3

Status: **binding contract** for issues #2–#9. Change it only through a pull request that every
affected owner approves. Companion contracts: [COORDINATION.md](COORDINATION.md) (tasks and
documents), [INDEX.md](INDEX.md) (index placement and visibility in designs A and B),
[NETWORK.md](NETWORK.md) (local mode and the laboratory PCs), [DATAMART.md](DATAMART.md) (SQLite
schema, reused by design A).

## 1. What changes from Stage 2

Stage 2 ran the pipeline as separate Java processes on one machine, coordinated by choreography
through an ActiveMQ broker, with one shared `data/` folder and one SQLite datamart. Stage 3 runs the
same pipeline on a **cluster of physical machines**, with every service replicated on at least two
machines (brief §2.1). Section 8 of the Stage 2 architecture listed what depended on a single host;
this is how each item is replaced:

| Stage 2 (one host) | Stage 3 (cluster) | Where |
|---|---|---|
| `localhost` addresses | real addresses; workers register in Consul | #6 |
| Shared `data/` folder | documents in a replicated Hazelcast map + local disk copy | COORDINATION.md §4 |
| File locks, atomic rename between replicas | task claims with leases in Hazelcast | COORDINATION.md §3 |
| Embedded single broker (single point of failure) | task state in Hazelcast, replicated on two members | COORDINATION.md |
| One SQLite file, one writer | A: one SQLite copy per search worker · B: partitioned in-memory index | INDEX.md |
| nginx with a static upstream | nginx upstream rendered by Consul Template from ready instances | #6 |
| Three jars (ingestion, indexing, search) | **one jar `worker.jar`**, roles chosen by configuration | §4 |

Unchanged and reused: tokenizer, header parser, splitter, downloader, `BookIndexer`, TF-IDF ranking,
golden tests (`spec/`), the four-layer configuration (`AppConfig`) and the HTTP conventions
(`ServiceServer`).

## 2. The two compared designs

Both designs share everything in this document except **where the inverted index lives and how an
update reaches the search instances** (brief §3). Crawling, coordination, document storage, gateway,
tokenizer, corpus, query set and ranking formula are identical, so a difference in the measurements
can be attributed to that decision (brief §4.1).

| | Design A — complete local index copies | Design B — distributed in-memory index |
|---|---|---|
| Index placement | every search worker holds a full SQLite copy on its own disk | one logical index partitioned over the RAM of all members, 1 backup per partition |
| Update propagation | indexers publish versioned **deltas**; each search worker applies them to its copy | indexers update the shared partitions directly |
| Query computation | local only (no network during a query) | postings fetched from (or scored on) the members that own them |
| Visible to search when | the worker has applied the delta (local version) | the book is in the replicated list `index.visible` |
| Expected strength | query latency, independence from other members during a query | freshness, total memory |
| Expected cost | N copies of the index, publication delay, bootstrap of a new copy | remote access, rebalancing when a member leaves |

Details and exact rules: [INDEX.md](INDEX.md).

## 3. Diagrams

### 3.1 Physical deployment (both designs)

```mermaid
flowchart LR
    C["clients / bench-client"] -->|"GET /api/search, /documents/..."| GW
    subgraph M1["lab PC 1"]
        GW["gateway: nginx + Consul Template<br/>(supporting)"]
        CS["Consul server<br/>(supporting)"]
        MR["corpus mirror<br/>(supporting)"]
        W1["worker-1<br/>roles crawl,index,search<br/>+ Hazelcast member"]
    end
    subgraph M2["lab PC 2 (… lab PC N)"]
        CA["Consul agent<br/>(supporting)"]
        W2["worker-2<br/>roles crawl,index,search<br/>+ Hazelcast member"]
    end
    GW -->|"ready instances only"| W1 & W2
    W1 <-->|"Hazelcast TCP 5701"| W2
    W1 -. register + checks .-> CS
    W2 -. register + checks .-> CA
    CA -. gossip .-> CS
    W1 & W2 -->|crawl| MR
```

The cluster runs on the **laboratory PCs** (decided by the professor, 9 Dec 2026); the diagram
shows the minimum of two, the same layout extends to every PC available. Each service (crawl, index,
search) has at least one instance on each PC, so at least two instances on distinct physical
computers (brief §2.1). More workers per machine are **process
scaling** and are reported as such. Supporting infrastructure (gateway, Consul, mirror) is not an
application worker and is listed separately (brief §2.2).

### 3.2 Life of a book (both designs)

```mermaid
sequenceDiagram
    participant J as job submitter
    participant T as tasks (IMap)
    participant Cr as crawl role (any worker)
    participant D as documents (IMap)
    participant Ix as index role (any worker)
    participant S as search role (any worker)
    J->>T: crawl:<id> PENDING
    Cr->>T: claim (lease)
    Cr->>D: put document + sha256 (sync backup)
    Cr->>T: putIfAbsent index:<id> PENDING, then crawl:<id> DONE
    Ix->>T: claim index:<id> (lease)
    Ix->>D: get document
    Ix->>Ix: tokenize + build postings (Stage 2 BookIndexer)
    alt design A
        Ix->>T: publish delta vN, index:<id> DONE
        S->>S: apply delta vN to local SQLite copy
    else design B
        Ix->>Ix: merge postings into partitions, set visible
        S->>S: read partitions at query time
    end
```

## 4. Workers and roles

A **worker** is one JVM running `worker.jar`. It always contains:

- a Hazelcast member (shared state, coordination, design B index);
- an HTTP server (internal API, health checks, search routes);
- one runner per configured role.

| Setting | Meaning | Example |
|---|---|---|
| `WORKER_ROLES` | any non-empty subset of `crawl,index,search` | `crawl,search` |
| `NODE_ID` | physical machine name (default: host name) | `lab-pc-01` |
| `WORKER_ID` | process identity (default: new UUID at each start) | `3f2c…` |
| `DESIGN` | `A` or `B` | `B` |
| `SERVER_PORT`, `ADVERTISE_HOST` | HTTP port and the address other machines use | `7100`, `192.168.1.10` |
| `HZ_MEMBERS`, `HZ_PORT` | Hazelcast member list (TCP-IP, no multicast) and port | `192.168.1.10,192.168.1.11` |

All keys and defaults: `worker/src/main/resources/worker.properties`. A worker takes another role
by changing `WORKER_ROLES` and restarting: no source change (brief §2.2). Roles are plugged in by
`RoleFactory` (one place for #3, #4, #5); until then each role is a placeholder that is always ready.

Every log line is one JSON object with `node_id`, `worker_id`, `design`, `roles` and, when present,
`task_id` (task being processed) and `request_id` (HTTP request). These fields are the evidence for
the node-by-task matrix (#9) and the fault timelines (#7).

## 5. Processes, replicas, threads

| Thing | Count | Notes |
|---|---|---|
| Physical machines | N ≥ 2 | laboratory PCs (official runs, chaos tests, video); N to be recorded in the report. Local mode: 1 (development only). |
| Workers per machine | 1 (baseline) … 3 | more than one = process scaling |
| Hazelcast members | = workers | embedded; partition backups always on another member, on another machine when possible |
| Role threads | per role, set by #3–#5 | e.g. crawl task loops, design A sync thread |
| HTTP threads per worker | `server.threads.min/max` (8/64) | Jetty |
| Data replicas | documents: 2 copies (owner + 1 backup) · A: 1 index copy per search worker · B: 2 copies per partition | brief §2.1: data replicas are not service replicas |

## 6. Interfaces

| Kind | Route / channel | Reached by | Defined in |
|---|---|---|---|
| Public search API | `GET /api/search?q=...` and `GET /documents/{w1}+{w2}` on the gateway | clients, professor's load client | #6 (path translation documented there) |
| Search on a worker | `GET /search?q=...` | gateway only | #4, #5 |
| Health | `GET /health/live`, `GET /health/ready` | Consul checks | this document, #6 |
| Status | `GET /status` (identity, roles, cluster members, role status) | scripts, operators | this document |
| Admin | `/admin/...` (jobs, rebuild) | scripts, operators | #2 |
| Shared state | Hazelcast maps listed in COORDINATION.md and INDEX.md | workers | those documents |

Every response carries `X-Request-ID` (the gateway's, or a new one) and `X-Served-By`
(`node_id/worker_id`). Health, status and admin routes are **not** exposed by the gateway.

## 7. What the cluster still depends on

Replicating every application service does not remove these dependencies (brief §2.3):

| Component | Instances | If it fails | Mitigation / how it is reported |
|---|---|---|---|
| Gateway (nginx + Consul Template) | 1, on machine 1 | no public search API | limit test in #7; clients may call workers directly |
| Consul server | 3 on 3 different PCs when N ≥ 3 (quorum: tolerates 1 loss); 1 if only 2 PCs | without quorum: routing frozen at the last rendered upstream | limit test in #7 |
| Corpus mirror | 1, on machine 1 | crawling stops; search and indexing continue | declared; crawl tasks retried after recovery |
| Hazelcast | 1 member per worker | loss of members up to the backup count: backups promoted, no data loss; network partition: split brain | COORDINATION.md §6 |
| Laboratory network | 1 LAN | split brain | limit test in #7 |

Concurrent loss of 2–3 nodes (brief §5.1) needs at least 3–4 lab PCs and a Hazelcast backup count
of at least the number of nodes lost (`backup-count=2` for 2 losses). With only 2 PCs it cannot be
run (losing both is losing everything) and the report states it instead of testing it.
