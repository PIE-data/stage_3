# Design B: loss of one PC after the readiness fix (#30), 11 Dec 2026

Draft: raw data in `results/chaos/B-fix-run-01..03/` (from the lab archive `chaos-B-fix.tar.gz`).

## Set-up

- PCs: second lab set (`results/network/lab-pcs.md`, "Second PC set"), commit `1cac213`
  (fix of #30 from `edd3b60`), design B, one worker per PC, `HZ_BACKUP_COUNT=1`.
- Before the runs: job `job-20261211-164810-97b4` (tier 1000) → crawl 1000 DONE, index 1000 DONE,
  1000 documents; mirror 1000 unique books, 0 duplicates; verify through the gateway 300 equal,
  0 different (`results/lab/B-fix-verify/`). Evidence: `results/network/2026-12-11-deploy-B.txt`.
- Fault: on lab-pc-105, `date -u +%T.%N; pkill -9 java; pkill -9 consul` (worker and Consul
  agent killed together); recovery: `deploy.py stop` + `deploy.py start` on lab-pc-105.
- Measurement on lab-pc-109: `scripts/chaos/queries.py run` (query `tracy averred` through the
  gateway every 0.1 s, compared with the expected result), `scripts/chaos/observe.py` (Consul and
  gateway backends every 0.5 s), and a readiness probe on lab-pc-108 every 0.2 s
  (`ready-108.log`).
- Reference clock: lab-pc-109. Kill times are read on lab-pc-105 (offset about −0.4 to −0.6 s).

## Results

| Run | Queries | Non-200 | Wrong answers | Not-ready on lab-pc-108 | Kill (lab-pc-105 clock) | Gateway 5 → 4 backends | Back to 5 backends |
|---|---|---|---|---|---|---|---|
| 01 | 2014 | 0 | 0 | 0 | 16:58:52.90 | 16:59:00.21 (≈ 6.8 s) | 17:00:10.71 (10.5 s after the restart mark) |
| 02 | 5215 | 0 | 0 | 0 | 17:08:44.00 | 17:08:50.46 (≈ 6.0 s) | 17:13:00.96 (≈ 4 min 16 s after the kill) |
| 03 | 2107 | 0 | 0 | 0 | 17:19:41.08 | 17:19:48.34 (≈ 6.9 s) | 17:21:22.84 (agent registered 17:21:17.34) |

Before the fix (10 Dec, three runs, raw data lost): after the rejoin every worker reported
NOT_READY ("search: index partitions migrating") for 3–4 s and the gateway returned 63–67 × 503.
After the fix: 0 × 503 and 0 NOT_READY in the three runs. The two sets of runs used different PCs
with the same hardware.

During the ≈ 6–7 s before Consul marked lab-pc-105 critical, the gateway still had it as an
upstream; no request failed because nginx retries the next upstream on connection errors
(`proxy_next_upstream error timeout http_502 http_503 http_504`, two tries).

## Deviations

- Run 01: the `fault` phase was not marked; `summary.json` counts the fault period as baseline.
  Kill time in `fault-105.txt`.
- Run 02: the `fault` mark (17:07:20.76) came about 84 s before the kill, the `recovery` mark
  (17:08:51.44) came before the restart, and the first start was apparently not executed (no
  Consul change until 17:12:54), so lab-pc-105 stayed out for about 4 minutes. `summary.json`
  phases are not valid for this run (`NOTE.txt`). The raw data are kept: they show four minutes
  with four PCs and no failed request.
- Run 03: the `after` phase lasted about 9 s instead of 30 s.
- TODO: phases of runs 01 and 02 recomputed from `queries.jsonl` with the real kill and rejoin
  times → `summary-resegmented.json` (the original `summary.json` is not changed).
