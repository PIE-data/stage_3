# Local discovery evidence

These runs exercise discovery and gateway routing on one machine. They are not
the two-machine A/B experiments, a throughput benchmark or data-integrity proof.
Keep raw files unchanged; record corrections and limitations here.

## Run 20261208T162022.368429Z-B-local

Design B ran under Ubuntu/WSL with three original workers and an additional
Search worker. The additional worker joined, was killed with SIGKILL and was
restarted on the same HTTP port with a new worker identity. Consul was version
1.21.5. The seed reported an empty index (version 0, zero visible books).

| Observation | Seconds |
|---|---:|
| Start to first observed passing Consul checks | 7.685 |
| Start to gateway configuration inclusion | 7.964 |
| Start to first successful response from the new worker | 8.288 |
| SIGKILL to first observed non-passing check | 0.591 |
| SIGKILL to removal from gateway configuration | 0.872 |
| Restart to first successful response from the recovered worker | 8.663 |

Durations are differences of monotonic timestamps in `events.jsonl` and agree
with `summary.json`. They include startup and observation delays where applicable;
configuration inclusion is not itself proof of a completed nginx reload.

All 102 sampled requests returned HTTP 200: 101 before cleanup and one during
cleanup. Each has a unique request ID matching `access.jsonl`. The initial
script wrote its summary before cleanup, so its status counter contains 101.
The newer script writes both the pre-cleanup and whole-run counts explicitly.
No outage was observed at these sampled requests; this does not prove continuous
availability between samples or availability under load.

One access-log entry attempted the killed endpoint `127.0.0.1:47033`, received
a connection refusal and retried `127.0.0.1:7111` successfully. The nginx error
and warning at that point are consistent with the injected fault. There was
at most one Consul registration for the additional endpoint throughout the run;
restart replaced its worker identity. The recovered worker later shut down
gracefully and its registration and configured endpoint were removed.

The run ended with `cleanup_complete` and `trace_passed` under the original
completion condition (successful query, safe seed cluster, extra endpoint gone).
The final Consul snapshot still marked the original worker on port 7111 as
not ready, citing partition migration, while port 7121 was passing. Therefore
this run does not establish that all baseline Consul checks had converged at
completion. The newer trace waits for the original membership, every original
worker's passing checks and exactly the original Search configuration, and
stores the seed cluster status in every sample. Re-run it for that stronger check.

The difference between UTC and monotonic timestamps changed by approximately
0.852 seconds during this run. Use monotonic `elapsed_s` for durations; do not
derive precise cross-process intervals solely from the raw wall-clock values.

Reproduce the procedure with `python3 scripts/trace-discovery.py` after starting
the local B cluster and gateway as described in `docs/GATEWAY.md`. Each run gets
a new directory. Its complete evidence includes metadata, samples, events,
summary, gateway logs and the joining/recovered worker logs.
