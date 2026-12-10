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

## Run 20261208T165512.391360Z-B-local

The strengthened trace completed with `cleanup_verified=true` and a final
`trace_passed` event. At completion the original three Hazelcast members were
present, the cluster was safe, the original Consul checks passed and nginx's
configuration contained the two original Search endpoints (7111 and 7121).

There were 161 sampled queries: **143 HTTP 200 and 18 HTTP 503**. Of the 503s,
10 occurred during join and 8 after SIGKILL; recovery and cleanup had none.
All 18 gateway access entries had no upstream attempt. During join, both Search
readiness checks reported `search: index partitions migrating`. After SIGKILL,
both original Search readiness checks timed out; the killed worker's live check
reported connection refusal. The eligible pool became empty and nginx returned
503. These observations establish recovery with transient unavailability, not
uninterrupted service. They do not prove why the readiness requests timed out.

| Observation | Seconds |
|---|---:|
| Start to first observed passing Consul checks | 27.112 |
| Start to gateway configuration inclusion | 27.442 |
| Start to first successful response from the new worker | 27.851 |
| SIGKILL to first observed non-passing check | 1.226 |
| SIGKILL to removal from gateway configuration | 1.593 |
| Restart to first successful response from the recovered worker | 7.748 |

The two consecutive failure sequences span monotonic sample start times
24.096–27.314 s (join) and 32.528–34.180 s (crash). Neighbouring successful
sample starts are 23.331/27.669 s and 32.207/34.451 s respectively. These are
sampling observations, not exact outage boundaries. The script records the
status before reading Consul and the configuration, so a sample can observe
HTTP 503 and then an already-restored configuration during propagation.

Both runs used the empty index and one physical machine. Raw data is retained
unchanged. Neither is evidence for full-workload or two-machine fault tolerance.

## Run 20261210T101041.334997Z-A-local

After design A was merged, the local deployment started three workers, all
reporting HTTP 200 readiness and a safe three-member Hazelcast cluster. The
additional Search worker joined the passing pool and served a public request.
It was killed with SIGKILL, left the gateway configuration, and a replacement
with a new worker ID served a public request on the same endpoint. The original
cluster and gateway pool were restored (`cleanup_verified=true`, `trace_passed`).

| Observation | Seconds |
|---|---:|
| Start to first observed passing Consul checks | 7.043 |
| Start to gateway configuration inclusion | 7.411 |
| Start to first successful response from the new worker | 8.071 |
| SIGKILL to first observed non-passing check | 1.096 |
| SIGKILL to removal from gateway configuration | 1.399 |
| Restart to first successful response from the recovered worker | 7.561 |

All 88 sampled requests returned HTTP 200 (87 before cleanup). The durations
come from the monotonic event timestamps and include observation intervals;
no 503 was seen at the sample instants. This is a local discovery and routing
check with the existing index state. It does not measure continuous
availability, answer integrity or tolerance to loss of a laboratory PC.
