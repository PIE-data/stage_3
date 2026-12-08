# Query recording during a fault (issue #7)

The recorder sends public `/api/search` requests throughout a run and writes
UTC timestamps, phase, latency, HTTP status, request ID, serving worker, index
version, response size/digest and classification to `queries.jsonl`. It keeps
the raw attempt for every retry. `events.jsonl` records phase transitions;
`summary.json` gives per-phase counts and latency percentiles. Use a stable
query with a verified answer; values from an empty development index do not
establish integrity or recovery of the real corpus.

Start the deployment and locate its gateway runtime directory (`nginx.conf`
and `logs/membership.jsonl` are inside it). For `scripts/deploy.py`, the
directories are under `~/s3-cluster/<mode>-<design>-andrea/gateway/`.

Run the recorder in a separate terminal **before** the failure injection:

```bash
python3 scripts/chaos/queries.py run --output results/chaos/EXPERIMENT-RUN-01 \
  --gateway http://127.0.0.1:8080 --query 'sea' --expect-total 10 \
  --min-index-version 1 --interval 0.1 --timeout 3 --retries 1
```

The values `10` and `1` illustrate a *previously checked, stable* answer and
version; replace them with actual values from the corpus being tested. If the
index legitimately changes during crawling/indexing, use a stable reference
query or omit `--expect-total` and explicitly report that incomplete results
could not be assessed by reference. An index version below the declared
minimum is classified `stale`; without a minimum version, staleness cannot be
assessed. A malformed JSON response, inconsistent pagination, or a reference
total mismatch is classified `incomplete`. Non-200 HTTP responses and
connection errors are `failure`; timeouts are `timeout`. These categories are
per attempt, so a failed attempt followed by a successful retry remains in
the evidence.

While the query recorder is still active, start the observer in a third
terminal on Andrea's machine:

```bash
python3 scripts/chaos/observe.py --output results/chaos/EXPERIMENT-RUN-01 \
  --gateway-runtime "$HOME/s3-cluster/two-machine-b-andrea/gateway/ACTUAL-RUN-DIRECTORY"
```

Replace the directory with the one created by the current deployment. For
local mode, use `local-b-andrea`; for design A, use `a` instead of `b`.
`observations.jsonl` samples all Consul service health checks (including
critical entries) and the validated nginx backend configuration, recording
changes with the same phase markers and UTC timestamps as the query stream.
`gateway-access.jsonl`, `gateway-membership.jsonl`, `gateway-error.log` and
`gateway-template.log` contain only the part of each gateway log appended
while the observer was active. Stop the observer with Ctrl+C after the run;
its `observation-summary.json` reports snapshot and observation error counts.
An observation error is logged explicitly; an empty service list is not
silently treated as a healthy cluster.

In another terminal on the gateway machine, record each transition at the
moment it happens (use the same run directory):

```bash
python3 scripts/chaos/queries.py mark --output results/chaos/EXPERIMENT-RUN-01 --phase fault --note 'sent SIGKILL to ivan/worker-2'
python3 scripts/chaos/queries.py mark --output results/chaos/EXPERIMENT-RUN-01 --phase recovery --note 'restarted ivan/worker-2'
python3 scripts/chaos/queries.py mark --output results/chaos/EXPERIMENT-RUN-01 --phase after --note 'recovered worker served a query'
```

Stop both recorders with Ctrl+C after the `after` phase. Alternatively set
`--duration SECONDS` in advance; both ways finalize `summary.json`. The
`fault` event should follow the actual kill/disconnection, and `recovery`
should follow the actual restart. Retain the command outputs, Consul health
and nginx membership/access logs, plus worker logs and issue #2 takeover
logs, under the same run ID. Record the UTC instants of the actual fault and
restore separately: manually adding a phase marker is not a measurement of
network interruption or recovery by itself.

For each design on two machines, collect at least three runs per scenario:
healthy baseline, loss of a worker during queries and crawl/index tasks, and
restart/recovery. Also test node disconnection and network partition as
separate scenarios, recording the affected roles and the remaining support
services. Compare outcomes against the declared tolerance for that design;
do not infer tolerance from success rates alone. Loss of the machine hosting
the sole gateway or Consul server is a documented infrastructure limit.
Keep raw logs alongside the summary in `results/chaos/` and use distinct
run IDs. The program does not shut down a worker or change networking: the
fault must be induced on the named machine and logged with the actual command.

Run `python3 scripts/chaos/test_queries.py` and
`python3 scripts/chaos/test_observe.py` to check both recorders against
in-process HTTP servers without modifying a real cluster.
