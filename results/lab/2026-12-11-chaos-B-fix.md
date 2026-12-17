# Design B: loss of one PC after the readiness fix (#30), 11 Dec 2026

**Raw data lost.** The lab PCs erase everything at shutdown and were switched off at about 17:55,
before the run folders (`results/chaos/B-fix-run-01..03/`) had been copied off lab-pc-109. The
values below were read from the terminal output of the tools during the runs (`summary.json`
printed with `head`, backend changes printed from `observations.jsonl`, the readiness log filtered
with `grep -v ' 200 '`, kill times printed by `date` on lab-pc-105). They cannot be re-checked
from raw files. The raw files of the three runs of 10 Dec (before the fix), thought lost too,
were found later: `results/chaos/B-run-01..03/` (see `2026-12-10-design-B.md`).

## Set-up

- PCs: second lab set (`results/network/lab-pcs.md`, "Second PC set"), commit `1cac213`
  (fix of #30 from `edd3b60`), design B, one worker per PC, `HZ_BACKUP_COUNT=1`.
- Before the runs (raw evidence kept): `results/network/2026-12-11-deploy-B.txt` (5 workers ready,
  `members=5`, `safe=True`; crawl 1000 DONE, index 1000 DONE, 1000 documents; mirror 1000 unique
  books, 0 duplicates) and `results/lab/B-fix-verify/` (300 identical, 0 different through the
  gateway).
- Fault: on lab-pc-105, `date -u +%T.%N; pkill -9 java; pkill -9 consul` (worker and Consul
  agent killed together); recovery: `deploy.py stop` + `deploy.py start` on lab-pc-105.
- Measurement on lab-pc-109: `scripts/chaos/queries.py run` (query `tracy averred` through the
  gateway every 0.1 s, compared with the expected result), `scripts/chaos/observe.py` (Consul and
  gateway backends every 0.5 s), and a readiness probe on lab-pc-108 every 0.2 s.
- Reference clock: lab-pc-109. Kill times are read on lab-pc-105 (offset about −0.4 to −0.6 s).

## Results

| Run | Queries | Non-200 | Wrong answers | Not-ready on lab-pc-108 | Kill (lab-pc-105 clock) | Gateway 5 → 4 backends | Back to 5 backends |
|---|---|---|---|---|---|---|---|
| 01 | 2014 | 0 | 0 | 0 | 16:58:52.90 | 16:59:00.21 (≈ 6.8 s) | 17:00:10.71 (10.5 s after the restart mark) |
| 02 | 5215 | 0 | 0 | 0 | 17:08:44.00 | 17:08:50.46 (≈ 6.0 s) | 17:13:00.96 (≈ 4 min 16 s after the kill) |
| 03 | 2107 | 0 | 0 | 0 | 17:19:41.08 | 17:19:48.34 (≈ 6.9 s) | 17:21:22.84 (Consul agent back 17:21:17.34) |

Phases printed for run 03: baseline 728, fault 1080, recovery 212, after 87 queries, all 200.

Before the fix (10 Dec, three runs, `results/chaos/B-run-01..03/`): after the rejoin every worker
reported NOT_READY ("search: index partitions migrating") for 3–4 s and the gateway returned
63–67 × 503; in runs 01 and 02 the kill also caused 23 × 502.
After the fix: 0 × 503 and 0 NOT_READY in the three runs. The two sets of runs used different PCs
with the same hardware.

During the ≈ 6–7 s before Consul marked lab-pc-105 critical, the gateway still had it as an
upstream; no request failed because nginx retries the next upstream on connection errors
(`proxy_next_upstream error timeout http_502 http_503 http_504`, two tries).

## Deviations

- Run 01: the `fault` phase was not marked, so the recorder counted the fault period as baseline
  (no per-phase split for this run).
- Run 02: the `fault` mark (17:07:20.76) came about 84 s before the kill, the `recovery` mark
  (17:08:51.44) came before the restart, and the first start was apparently not executed (no
  Consul change until 17:12:54), so lab-pc-105 stayed out for about 4 minutes. The per-phase
  counts of this run are not meaningful; the totals are (four minutes with four PCs, no failed
  request).
- Run 03: the `after` phase lasted about 9 s instead of 30 s.
