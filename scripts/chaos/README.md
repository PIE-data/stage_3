# Chaos runs (issue #7)

Use the same `scripts/deploy.py --mode cluster --hosts deploy/hosts.json --node lab-pc-01`
configuration for both designs. Lab PC names and addresses come from the ordered hosts JSON.
Start all nodes and verify `/status` reports `cluster.safe=true` on **every worker**
before injecting faults. Keep the sole gateway on a surviving PC; losing it is a
separate infrastructure limit. Run the recorder and observer on the gateway PC.
For multi-PC fault commands, use SSH access to the lab PCs without interactive
password prompts (`BatchMode=yes`) and a checkout at `--remote-root` on every
remote PC. SSH and Python must be available to the lab user; no administrator
rights are required for worker/Consul process faults.

## Record queries and cluster state

For the tier-1000 corpus, use an exact query from the reference file:

```bash
python3 scripts/chaos/queries.py run --output results/chaos/B-run-01 \
  --gateway http://LAB_GATEWAY_IP:8080 --query 'tracy averred' \
  --expected results/bench/expected-tier1000.tsv --min-index-version 1 \
  --interval 0.1 --timeout 3 --retries 1
python3 scripts/chaos/observe.py --output results/chaos/B-run-01 \
  --consul http://LAB_CONSUL_IP:8500 \
  --gateway-runtime "$HOME/s3-cluster/cluster-b-lab-pc-01/gateway/ACTUAL-RUN-DIRECTORY"
```

Run the observer in another terminal while the recorder is still active.
Replace the addresses, gateway node and actual gateway runtime directory. The
reference TSV holds `sha256 TAB total TAB query` for 300 queries captured with
`limit=10`; `--expected` sends `limit=10` and checks the entire raw JSON body.
A 200 with a wrong ranking, missing book or other changed body is classified
`incomplete`, even when `total` matches. Use the same corpus and answer format
as the benchmark reference. `--expect-total` is optional and must agree with
its reference row. With a changing corpus, an old reference cannot prove
integrity; record the expected dataset version. Without `--expected`, the
recorder checks pagination and optionally `--expect-total` and
`--min-index-version` only. Non-200 and connection errors are `failure`;
timeouts are `timeout`; lower index versions are `stale`. Every retry and
its response digest, request ID, backend, latency, HTTP status and phase is
written to `queries.jsonl`. The final `summary.json` counts attempts and
latency by phase; `observations.jsonl` captures Consul checks and gateway
upstream changes with timestamps.

## Process fault and recovery

Use the coordinator on the gateway PC. Specify its node name with
`--local-node` to skip SSH to that PC; omit it if the gateway is a separate
client PC. `--remote-root` is the absolute checkout path on the remote PCs.
The following examples target worker-2 on lab-pc-02, then all workers on two
other lab PCs concurrently; choose survivor nodes so the gateway and
required Consul quorum remain available for the test.

```bash
python3 scripts/chaos/fault.py kill --mode cluster --design B \
  --hosts deploy/hosts.json --node lab-pc-02 --worker worker-2 \
  --remote-root /home/lab/stage_3 --run-dir results/chaos/B-run-01
python3 scripts/chaos/fault.py restart --mode cluster --design B \
  --hosts deploy/hosts.json --node lab-pc-02 --worker worker-2 \
  --remote-root /home/lab/stage_3 --run-dir results/chaos/B-run-01
python3 scripts/chaos/fault.py kill-node --mode cluster --design B \
  --hosts deploy/hosts.json --node lab-pc-02 --node lab-pc-03 \
  --remote-root /home/lab/stage_3 --run-dir results/chaos/B-run-02
python3 scripts/chaos/fault.py restart-node --mode cluster --design B \
  --hosts deploy/hosts.json --node lab-pc-02 --node lab-pc-03 \
  --remote-root /home/lab/stage_3 --run-dir results/chaos/B-run-02
```

Use `--ssh-user USER` if the lab account differs. Add `--include-consul` to
`kill-node` **and** `restart-node` to fault and restore the local Consul agent
as well. The coordinator inspects the status of every worker on every host and
rejects a fault when any reports `cluster.safe=false` or cannot be inspected.
`--force` bypasses this safety check; record why it was needed. Each command
verifies the live managed JAR, its environment and PID, then uses a Linux
pidfd to avoid PID reuse. Multi-PC fault actions launch via SSH concurrently
and append a **single** `fault` event with the actual PIDs, affected roles and
per-process signal timestamps; restart writes a `recovery` event with its
start time and the new PIDs. A partial failure is recorded with errors and
returns nonzero. Clock synchronization across PCs is necessary to compare
remote timestamps. A restart starts only the selected worker(s) with the
existing `worker.env`; it does not regenerate the deployment or restart the
survivors. Wait until `/health/ready` and Consul report recovered Search
workers, then mark the `after` phase:

```bash
python3 scripts/chaos/queries.py mark --output results/chaos/B-run-01 \
  --phase after --note 'recovered worker served a query'
```

For local development use `--mode local --node local` without SSH or a hosts
file. Node disconnection and network partition are separate tests: an entire
machine becoming unreachable also loses its Consul/gateway services. A
process-only `kill-node` does **not** simulate a network outage or loss of the
whole operating system; label the scenario accordingly. To measure a true
machine/network loss on lab PCs, coordinate the network intervention with the
lab administrator, capture its start and restore times, and mark the phases
on the gateway. Do not infer machine-failure tolerance solely from process
kills. Repeat at least three runs per design/scenario with querying and
crawl/index work active; keep run IDs, raw logs, declared tolerance, query
outcomes, takeover logs, gateway logs and time-to-recovery in `results/chaos/`.
The single gateway is a known limit, so its host should survive the primary
worker/node-loss experiments.

Run `python3 scripts/chaos/test_queries.py`, `python3 scripts/chaos/test_observe.py`
and `python3 scripts/chaos/test_fault.py` for isolated recorder and process
checks; live lab measurements remain to be collected.
