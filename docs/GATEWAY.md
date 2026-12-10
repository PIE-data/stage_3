# Search gateway

The gateway requires Python 3, nginx and Consul Template 0.41.2. The worker registration
was exercised with Consul 1.21.5. Run the gateway from Linux or WSL 2.

After starting Consul and the workers with `CONSUL_AGENT_URL` set, run from the repository root:

```bash
python3 scripts/gateway.py --design B
```

The foreground supervisor starts Consul Template and nginx. Ctrl+C stops both processes.
nginx listens on `127.0.0.1:8080`. Use `--bind 0.0.0.0` for the lab gateway and
`--consul http://HOST:8500` for its Consul agent. Choose `--design A` for design A.
The selected design must have its Search role implemented and ready.

The executables are resolved from PATH, then from `~/.local/share/pie-stage3/bin/`.
nginx normally comes from the Linux distribution. Each invocation creates a new directory
under `~/s3-gateway/` and prints its path. `--run-dir /absolute/path` selects a new runtime
directory explicitly.

## Discovery and reload

Consul Template queries healthy services named `pie-worker` with the `search` tag,
then filters their `design` metadata. It renders `deploy/gateway/nginx.ctmpl`.
The supervisor checks each changed rendering with `nginx -t`, atomically replaces
the active configuration and sends SIGHUP to the nginx master. Invalid renderings
are logged and the previous active configuration continues serving.

The template waits 200 ms to 1 s to coalesce changes. The supervisor polls the
rendered file every 200 ms. Worker HTTP checks have a 2 s interval and a 1 s timeout.
Measure effective propagation using backend request IDs in the real deployment.

An empty eligible pool produces HTTP 503. If Consul becomes unreachable,
Consul Template retries and the last rendered configuration stays active.
nginx can temporarily mark failed upstreams unavailable through its passive checks.

## Public API

| Public request | Worker request |
|---|---|
| `GET /api/search?q=sea&language=en&offset=0&limit=20` | `GET /search?q=sea&language=en&offset=0&limit=20` |
| `GET /documents/sea+ship` | `GET /search?q=sea+ship`, decoded as the two-word query `sea ship` |
| `GET /documents/caf%C3%A9+mar?limit=2` | `GET /search?q=caf%C3%A9+mar&limit=2` |

The alias takes exactly two nonempty URL-encoded terms separated by a literal `+`.
UTF-8 characters and reserved characters inside a term must be percent encoded.
Filters and pagination parameters are forwarded. Supplying another `q` through the
alias produces a duplicate parameter and the worker rejects it.

Both public locations accept GET. Other methods return 405.
Malformed aliases return 400. Routes outside the public search API return 404,
including `/health/*`, `/status`, `/admin/*`, `/internal/*` and direct `/search`.
The public contract is `api/gateway.yaml`.

nginx preserves a client's `X-Request-ID` or generates one when absent, sends
it to the worker and returns it once to the client. The access log records the
same value. The worker supplies `X-Served-By` in the form `node_id/worker_id`.
An HTTP error generated before reaching a worker has no backend identity.

## Evidence

The runtime directory contains:

- `nginx.conf` with the last validated configuration
- `candidate.conf` with the latest Consul Template rendering
- `logs/access.jsonl` with request IDs, backend identities, upstream attempts, status and latency
- `logs/membership.jsonl` with the selected endpoints and configuration action timestamps
- `logs/template.log`, `logs/nginx-process.log` and `logs/error.log` for diagnostics

A `reload_requested` event records when the supervisor signals nginx.
Confirm actual routing from access logs and backend responses when measuring recovery.

## Verification

```bash
python3 scripts/test-gateway.py
python3 scripts/test-trace-discovery.py
curl -i 'http://127.0.0.1:8080/api/search?q=sea'
curl -i 'http://127.0.0.1:8080/documents/sea+ship'
```

The automated test runs real nginx and Consul Template against a controlled HTTP
implementation of the Consul health API and two HTTP backends. It checks route
translation, encoded terms, filters, request IDs, backend identities, private paths,
method handling, role/design/readiness filtering and configuration reloads. It also
checks empty-pool HTTP 503 and restored service after a backend returns.
The test owns and stops its processes and uses a temporary runtime directory.

The lab-PC A/B traces, real workload and fault tests must also be recorded
for issues #6 and #7.

## Local discovery trace

After building the latest worker JAR and starting the local deployment and gateway:

```bash
python3 scripts/trace-discovery.py
# For the local A deployment, after stopping B:
python3 scripts/trace-discovery.py --design A
```

The trace starts an additional Search worker on a free HTTP port in the existing
local Hazelcast cluster. It sends queries while observing Consul checks and the
gateway configuration. Once the new worker serves a request and the cluster is
safe, the script kills only that additional process with SIGKILL. It observes
removal from the passing pool and gateway configuration, then restarts a worker
on the same HTTP port and confirms a new worker identity serving requests.

The Consul service ID is derived from the advertised HTTP endpoint. Restarting on
that endpoint updates the previous service entry and its checks. The `worker_id`
metadata and `X-Served-By` still identify the current process.

Before starting and after stopping its additional worker, the script waits for
the original cluster membership to be safe, all original workers' live and ready
checks to pass in Consul, and the gateway configuration to contain exactly the
original Search endpoints. Ctrl+C also stops the additional worker.
A failed run can leave a critical Consul entry until its configured deregistration
timeout expires.

Results go to `results/discovery/<run-id>/`. The output contains `run.json`,
`events.jsonl`, `samples.jsonl`, `summary.json`, the additional worker's logs and
the portions of gateway logs written during the run. Timings use a single
monotonic clock. The summary distinguishes the first observed passing check,
configuration membership and successful backend response. Sampling and HTTP
response times bound the observation precision. Each sample also records the
seed's cluster status. The summary includes query counts both before cleanup and
for the entire run, plus `cleanup_verified`. A failed cleanup makes the command
fail; `events.jsonl` must end with `trace_passed` for a successful trace.

Run the trace separately for A and B with their respective deployments. The
default is B for compatibility with the earlier local evidence. Use `--heap`
when the local deployment uses a nondefault Java heap. Record request errors
as observed. The lab-PC experiments and integrity validation require the
complete deployed corpus and workload.
