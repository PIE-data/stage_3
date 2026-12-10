# Data integrity and execution evidence (issue #9)

## Scope

Use one run ID per design, configuration, fault and repetition. Keep the same manifest, reference queries and worker URLs for all three captures. Official evidence must come from the lab PCs, not local development. Follow `docs/DEPLOYMENT.md`, `docs/BENCHMARK.md` and `scripts/chaos/README.md` for deployment, load and fault injection. Run the existing continuous query recorder throughout the fault; snapshots do not establish uninterrupted availability.

## 1. Before, during and after

From the client/observer PC, capture the same endpoints before the fault, during the fault, and after the system has recovered and ingestion/indexing have finished. The following is an example for design B with two workers and a fresh tier-1000 deployment. Replace addresses and run ID with the actual configuration; list every worker via repeated `--backend`, and add `--search-backend` for every search worker if some workers lack the search role. The gateway argument is the root URL, without `/api`. Use a separate run ID for design A and each repetition.

```bash
RUN=lab-b-worker-loss-01
OUT=results/integrity/$RUN
COMMON=(--run-id "$RUN" --design B --manifest spec/corpus/manifest_1000.txt \
  --expected results/bench/expected-tier1000.tsv \
  --backend http://10.20.30.11:7101 --backend http://10.20.30.12:7101 \
  --gateway http://10.20.30.11:8080)
python3 scripts/reconcile.py capture "${COMMON[@]}" --phase before --output "$OUT/before.json"
# Start fault using the coordinated chaos procedure; capture while the fault is active.
python3 scripts/reconcile.py capture "${COMMON[@]}" --phase during --output "$OUT/during.json"
# Restore nodes, wait until all tasks are DONE and all indexes have caught up.
python3 scripts/reconcile.py capture "${COMMON[@]}" --phase after --output "$OUT/after.json"
python3 scripts/reconcile.py compare --before "$OUT/before.json" --during "$OUT/during.json" \
  --after "$OUT/after.json" --output "$OUT/reconciliation.json"
```

The `before` snapshot must start before the fault; the `during` capture must finish before restoration if it is to be attributed entirely to the fault phase. Each response records its own UTC timestamp. Capturing a full manifest performs many read requests; measure capture time in a dry run, coordinate the fault window, and report any additional observation load. For short fault windows use the continuous chaos recorder plus a separately declared smaller corpus/reference experiment; never compare a subset to the tier-1000 oracle as though it were the same corpus. Avoid simultaneous capture during the official benchmark unless observation overhead is explicitly part of that experiment.

`--query 'exact query from TSV'` (repeatable) selects a smaller query set, without changing the document manifest. `--stable-queries` asserts the reference answers apply in all three phases: only use it for an unchanged logical corpus or independently validated stable queries. In experiments with concurrent ingestion the full-corpus oracle is applied only after convergence, and early query observations are marked `unverified_dynamic` unless otherwise verifiable. Use a verified stable query with `scripts/chaos/queries.py --expected ...` for continuous result verification; a stable total alone does not establish correct ranking or contents.

All requests are read-only: `/status`, `/health/ready`, `/admin/tasks/summary`, `/admin/documents/{book_id}`, `/admin/tasks/{task_id}`, `/internal/index/stats`, `/search`, and optionally public `/api/search`. The reference digest is the SHA-256 of the response bytes at `limit=10`. The final phase requires every manifest document to validate on every backend, final document counts to match the manifest, crawl/index tasks to be DONE, query bodies to match the independent reference, and all search replicas to report the complete index and matching final versions (A also requires zero lag). If the experiment intentionally contains permanent ingestion failures, report them separately; this strict check is not intended to silently exclude them.

## 2. Interpreting reconciliation

- `preserved`: a baseline document is valid at recovery and no read of it during the fault was unavailable/missing. `temporarily_inaccessible`: a baseline document was inaccessible/missing from at least one sampled backend during the fault, then present with its original checksums after recovery. This is a per-backend observation, not necessarily a public search interruption.
- `missing_after_recovery`: a previously observed valid document returns `document_not_found` on all expected backends in the final capture. Investigate again after quiescence and inspect disk copies before calling the loss permanent. `never_confirmed_stored`: absent at recovery without a valid baseline. HTTP errors/timeouts without positive absence evidence are `inconclusive_after_recovery`.
- `corrupt_or_changed`: invalid checksum, wrong identity or different checksums across phases or backends. `newly_stored`: valid at recovery but not previously confirmed. The endpoint recalculates both SHA-256 values server-side; this is not an independent transfer of the full text. For independent golden-corpus byte checks, use the existing golden tests and Stage 2 fixtures.
- `duplicated`: a search page repeats a logical book ID. Additional document keys/count mismatches and query digest mismatches are separately flagged. Hazelcast backup copies are expected, not duplicates; the keyed admin API cannot prove the absence of hidden duplicate postings across the entire index. The test only covers the declared corpus, observed document keys, counts and selected query results.
- `stale`: observed query version below the same target's baseline version; final design A lag and all final replica versions are also checked. Equal version does not prove equal contents: check the reference hash too. A and B have independent version counters and must not be compared numerically with each other.
- `retried_tasks`: records attempt counts and observed owners at each phase. Correlate with `lease expired, requeued`, `claimed ... attempt ...` and `completed ...` in worker logs to prove lease expiry, takeover and completion. A retry alone is not a data duplicate or proof of a lease expiry.

Exit code 0 means the final checks passed; 1 means checks failed or are inconclusive; 2 means invalid input. No missing logs or inaccessible endpoints are silently converted to success. Captures are non-atomic: conclusions concern sampled observations. A passing run demonstrates no observed data loss within this scope, not a proof of durability for every possible fault.

## 3. Node-by-task evidence

Copy raw JSON worker logs from every participating lab PC into the same run directory, keeping the node name in the path. Do not mix designs or runs. Pass every worker identity from deployment/status as `--expect-worker`, including restarted workers that participated, so a missing log cannot silently remove a worker from the matrix. Use actual node/worker IDs from `/status` or logs; illustrative values below are placeholders.

```bash
python3 scripts/node-task-matrix.py results/integrity/RUN/logs/node1/worker.log results/integrity/RUN/logs/node2/worker.log \
  --design B --expect-worker lab-pc-01/actual-worker-id-1 --expect-worker lab-pc-02/actual-worker-id-2 \
  --infrastructure Consul --infrastructure nginx --infrastructure corpus-mirror \
  --output results/integrity/RUN/node-task-matrix.csv
```

The matrix lists each physical node and worker separately, with the count of distinct completed task or search request IDs and one evidence ID, timestamp, source file and line per role. Java task claims and failed attempts are not counted as completions. A search request is counted only if the backend log records the completed query with its request ID; use gateway/chaos logs to establish that the client received the response. The companion JSON lists missing role evidence and infrastructure. If a worker is configured with a subset of roles, the script reports missing evidence for other roles until the required role execution is demonstrated; do not mark the matrix complete merely because processes started. Infrastructure is excluded from worker counts.

## 4. Per-design summary

For each real run, record the design, run ID, topology, scenario, actual maximum number of concurrently failed physical nodes, worker-process failures separately, backup count and whether the baseline was safe. Link continuous query observations, worker logs, reconciliation JSON and matrix. Use the template in `results/integrity/README.md`. Count no observed interruption only where continuous queries cover all phases and every recorded attempt succeeded (including attempts before retries). Record gaps/failed measurements as inconclusive. Count no observed data loss only where the recovered state passes reconciliation with the declared reference and all previously confirmed documents; report any unresolved differences separately. Report local dry runs separately from official results.

## 5. Script tests

```bash
python3 scripts/test_node_task_matrix.py
python3 scripts/test_reconcile.py
```

The tests use synthetic logs, synthetic captures and an in-process HTTP server. They require Python 3.10+ and the standard library only. They are not laboratory fault-tolerance evidence.
