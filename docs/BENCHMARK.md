# Comparative benchmark: design A vs design B (issue #8)

## 1. Question

How does a shared in-memory index (design B) change query latency (mean, p95, max), throughput
at saturation, index freshness and memory per node, compared with complete local index copies
(design A), on the same corpus and the same laboratory PCs?

The two designs differ only in index placement and update propagation (docs/ARCHITECTURE.md):
crawling, coordination, documents, tokenizer, gateway, corpus (tier 1000) and query set are the
same, so a difference in the figures comes from the index.

## 2. Rules

- **Equivalence before speed.** Every deployment is first checked with `verify`: all queries of
  `bench/queries-tier1000.txt` must give the same body as the reference. A deployment that
  differs is not measured. During load runs every answer is checked again (`wrong_results`).
- **Paired runs.** A and B on the same PCs, same heap (`JAVA_HEAP_MAX`), same gateway and nginx
  settings, same client machine, same commands. Only `DESIGN` changes.
- **Repetitions.** At least 3 repetitions of each measurement; the report gives mean and standard
  deviation over the repetitions (`aggregate.csv`), not one run.
- **Official figures only on the laboratory PCs.** Local mode (`scripts/run-local.sh`) is for
  developing and dry-running the scripts; its numbers are not reported.
- **Node scaling vs process scaling.** More PCs = node scaling. More workers on the same PC =
  process scaling, always reported as such.
- **The client is not a cluster node.** It runs on another PC, so it does not take CPU from the
  workers.

## 3. Reference answers

The reference is the Stage 2 search on the tier-1000 datamart (the same JSON that design B
reproduces, `DesignBClusterTest`), or design A once #4 is merged:

```bash
java -jar bench-client/target/bench-client.jar capture --url http://<reference>:<port> \
  --queries bench/queries-tier1000.txt --out results/bench/expected-tier1000.tsv
```

The file holds one line per query: `sha256 TAB total TAB query`. It is committed, so every run
is checked against the same answers.

## 4. Measurements

| Command | Measures | Output |
|---|---|---|
| `ingest` | job submitted by the client, then `/admin/tasks/summary` every second: stored documents/s (ingestion) and index tasks DONE/s (indexing, documents/s in A and B), each with its completion point, and the time until every backend reports lag 0 | `timeline.csv` |
| `verify` | equivalence with the reference, one request per query | `differences.csv` |
| `search` | closed-loop load at a fixed concurrency: q/s, latency mean/sd/p50/p90/p95/p99/max, errors, timeouts, wrong results, answers per backend (`X-Served-By`) | `requests.csv`, `timeline.csv` |
| `ramp` | the same with concurrency 1, 2, 4, ... until the error rate or the p95 passes its limit: peak q/s, the concurrency of the peak, the knee (where more clients add < 5 % q/s) | `ramp.csv` |
| `freshness` | time from a job submission until the new book is returned by EVERY ready search backend (and by the first one), with the client clock only | `freshness.csv` |
| `aggregate` | mean, sd, min, max of every numeric figure over the repetitions, per label | `aggregate.csv` |

Every measuring command writes `summary.json` with a **run id**, the options used and the client
host, and adds a row to `runs.csv` next to its folder. Every request carries
`X-Request-ID: <run id>-...`, so worker logs can be filtered by run. Figures in the report cite
their run ids.

Freshness: the cluster is first loaded with the first 900 books of tier 1000
(`POST /admin/jobs?manifest=1000&count=900`; with `LOAD=1` `bench-compare.sh` does it with
`ingest`, so the same load also gives the ingestion and indexing figures). The probe books are the last 100; each has a probe
term with df = 1 in the reference datamart:

```bash
tail -n 100 spec/corpus/manifest_1000.txt > /tmp/probe-books.txt
java -jar bench-client/target/bench-client.jar probes --datamart <tier-1000 datamart.db> \
  --books /tmp/probe-books.txt --n 30 --out results/bench/probes-tier1000.tsv
```

The client submits one book (`POST /admin/jobs?ids=N`) and polls `/search?q=<term>` on each
backend every 50 ms. Freshness therefore includes crawl, store, index and propagation, which is
what a user sees; the same path in A and B. A book can be measured once per deployment (after that
it is in the index), so the cluster is reset between repetitions. `bench-compare.sh` runs freshness
first, then submits the whole tier 1000 and waits until no crawl or index task is open, and only
then runs `verify` and the load measurements: every design is measured on the full index.
Before freshness and before verify it also waits until every search backend reports `lag 0`
(design A applies deltas after the index task is DONE): otherwise the first probe book waits
behind the backlog of the initial load (seen in the local dry run: 50 s for the first book,
0.25–1.8 s for the others).

CPU, memory and network per node come from `scripts/monitor.sh` (#6), started on every PC for the
duration of the runs; recovery figures come from the chaos tests (#7).

## 5. Running one configuration

```bash
mvn -q package -DskipTests
DESIGN=B CONFIG=lab-2pc URL=http://<gateway>:8080/api LOAD=1 \
  ADMIN=http://<pc1>:7101 BACKENDS=http://<pc1>:7101,http://<pc2>:7101 \
  PROBES=results/bench/probes-tier1000.tsv bash scripts/bench-compare.sh
```

The cluster must be **empty** (just deployed) when `LOAD=1` is used. Duration with the defaults:
load ≈ a few minutes, then per repetition 3 concurrency levels × (10 s + 60 s) and a ramp of 7 steps
× (5 s + 30 s) ≈ 8 min, so ≈ 30 min per design and configuration with 3 repetitions. A shorter
profile, the same for every run and stated in the report: `WARMUP=5 DURATION=30
RAMP_STEPS=1,2,4,8,16,32 STEP_DURATION=15` (≈ 4 min per repetition, ≈ 15–20 min per run).

Then the same with `DESIGN=A`, and both again for each configuration (2 PCs baseline, then more
PCs as available). Results: `results/bench/<config>/<design>/`. With Consul (#6) use
`CONSUL=http://<pc>:8500` instead of `BACKENDS`: the passing `pie-worker` instances with tag
`search` are read before every book (the Consul HTTP API must be reachable from the client PC).

For each configuration also record in `results/bench/<config>/setup.md`: hardware of every PC
(`results/network/lab-pcs.md`), which roles run where, heap, Hazelcast backup count, network.

## 6. Decision

The report compares A and B per configuration (tables and plots from `aggregate.csv` and
`ramp.csv`), states which design fits this workload and why, the trade-offs (memory per node,
freshness, behaviour when a node is lost), the limits of the measurements, and what would change
the decision. Inconclusive differences (overlapping mean ± sd) are reported as such.
