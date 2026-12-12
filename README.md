# PIE-data search engine — Stage 3

Distributed search cluster: the Stage 2 crawling, indexing and search services run as replicated
**workers** on several physical machines, coordinated through Hazelcast, discovered by Consul and
reached through an nginx gateway. Two designs are deployed and compared: **A** — complete local
index copies, **B** — distributed in-memory index (brief §3).

Status: worker roles, both index designs, discovery, benchmark and chaos-test tooling are implemented.
Laboratory deployment and official experiment evidence must still be verified before final acceptance.

## Quick start (local mode, one machine)

Linux or WSL 2, Java 17+, Maven 3.9+, curl, Python 3.

```bash
mvn verify                    # build every module and run the tests
scripts/run-local.sh          # 3 workers on this machine, one Hazelcast cluster
scripts/status-local.sh       # readiness, roles and cluster members of each worker
curl -s http://127.0.0.1:7101/status
scripts/stop-local.sh
```

First build: the Hazelcast pom lists extra Maven repositories that Maven tries (and waits for)
before Maven Central, which makes the first download very slow. Route every repository to Central
once, in `~/.m2/settings.xml` (everything this project needs is on Central):

```xml
<settings>
  <mirrors>
    <mirror>
      <id>central-for-all</id>
      <mirrorOf>*</mirrorOf>
      <url>https://repo.maven.apache.org/maven2</url>
    </mirror>
  </mirrors>
</settings>
```

Local mode is for development only: reported results come from the deployment on the laboratory PCs
([docs/NETWORK.md](docs/NETWORK.md)).

## Design documents

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — Stage 2 → Stage 3 changes, designs A and B, diagrams, workers and roles, interfaces, remaining dependencies
- [docs/COORDINATION.md](docs/COORDINATION.md) — tasks, leases, retries, document storage, faults
- [docs/INDEX.md](docs/INDEX.md) — index placement, update propagation and visibility rule of each design
- [docs/NETWORK.md](docs/NETWORK.md) — local mode, laboratory PCs (prerequisites, ports), network spike
- [docs/MONITORING.md](docs/MONITORING.md) — node/process CPU, memory and TCP/UDP network CSVs
- [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md) — shared local/lab-cluster lifecycle for designs A and B
- [docs/DATAMART.md](docs/DATAMART.md) — SQLite schema (Stage 2, reused by design A)
- [docs/SEARCH_SERVICE.md](docs/SEARCH_SERVICE.md), [docs/SEARCH_BENCHMARK.md](docs/SEARCH_BENCHMARK.md) — Stage 2 search API and JMH results
- [docs/GATEWAY.md](docs/GATEWAY.md) — Consul Template, nginx, public routes and gateway verification
- [api/gateway.yaml](api/gateway.yaml) — Stage 3 public search API
- [api/openapi.yaml](api/openapi.yaml) — inherited service schemas and Stage 2 HTTP contract

## Modules

| Module              | What it is                                                                         | Issue   |
| ------------------- | ---------------------------------------------------------------------------------- | ------- |
| `common`            | configuration, HTTP conventions, JSON, tokenizer, header parser, datamart          | Stage 2 |
| `ingestion-service` | library: download, split, datalake storage (used by the crawl role)                | #3      |
| `indexing-service`  | library: indexing logic (used by the index role)                                   | #4, #5  |
| `search-service`    | library: query parsing and TF-IDF ranking (used by the search role)                | #4, #5  |
| `worker`            | **the only deployable process**: Hazelcast member + HTTP server + configured roles | #1      |
| `bench-client`      | load generator, not deployed                                                       | #8      |

`mvn package` produces `worker/target/worker.jar` and `bench-client/target/bench-client.jar`.

## Running a worker

All behaviour comes from configuration (`worker/src/main/resources/worker.properties`). Any key can
be overridden by an external file (`CONFIG_FILE=...`), an environment variable (`worker.roles` →
`WORKER_ROLES`) or a JVM property (`-Dworker.roles=...`), later layers winning.

```bash
WORKER_ROLES=crawl,search NODE_ID=lab-pc-01 ADVERTISE_HOST=10.0.0.11 SERVER_PORT=7100 \
HZ_MEMBERS=10.0.0.11,10.0.0.12 DESIGN=A java -jar worker/target/worker.jar
```

| Key                                            | Meaning                                                         |
| ---------------------------------------------- | --------------------------------------------------------------- |
| `worker.roles`                                 | any subset of `crawl,index,search`                              |
| `node.id`, `worker.id`                         | machine name (default host name), process id (default new UUID) |
| `design`                                       | `A` or `B`                                                      |
| `server.port`, `server.bind`, `advertise.host` | HTTP port, bind address, address announced to others            |
| `hz.members`, `hz.port`, `hz.cluster.name`     | Hazelcast TCP-IP member list, port, cluster name                |
| `data.dir`                                     | local storage of this worker                                    |

Worker endpoints: `GET /health/live`, `GET /health/ready`, `GET /status`; internal admin routes
for jobs, tasks and documents ([docs/COORDINATION.md](docs/COORDINATION.md) §5), e.g.
`curl -X POST 'http://127.0.0.1:7101/admin/jobs?manifest=100&count=20'` then
`curl http://127.0.0.1:7101/admin/tasks/summary`. Every response carries
`X-Request-ID` and `X-Served-By`. Logs are one JSON object per line with `node_id`, `worker_id`,
`design`, `roles`, `task_id`, `request_id`.

## Stage 1 reference files

`spec/` holds the frozen Stage 1 inputs and oracles (stop words, language map, golden books,
expected hashes, corpus manifests, query sets); see [spec/README.md](spec/README.md). The golden
tests of Stage 2 (tokenizer, header parser, canonical datamart export) still run in `mvn verify`.

## Microbenchmarks (JMH)

Unchanged from Stage 2: benchmark classes under `src/test/java/.../benchmark`, settings in the
parent `pom.xml` (`jmh.*`), results in `results/jmh/`.

```bash
mvn -q install -DskipTests
mvn -pl common test-compile exec:exec -Djmh.include=TokenizerBenchmark
```

## Comparative benchmark (A vs B)

`bench-client` measures a deployment through HTTP only: equivalence with the reference answers,
latency under fixed concurrency, ramp to saturation, index freshness. One configuration:
`scripts/bench-compare.sh`. Method, rules and outputs: [docs/BENCHMARK.md](docs/BENCHMARK.md).

## Lab deployment and data integrity

See [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md) for the shared A/B lifecycle and prerequisites
(Linux, Java 17+, Python 3, Consul, curl; nginx and Consul Template on the gateway).
Hazelcast 5.5.0 and SQLite JDBC 3.46.1.0 are pinned in `pom.xml`.

On the lab PCs (Windows 11 + WSL2 Ubuntu 24.04, no administrator rights, erased at shutdown) one
script sets up each PC: `scripts/lab-setup.sh` (Temurin 17.0.21.1, Consul 1.21.5, Consul
Template 0.43.1, nginx 1.31.11, repository, jars, `~/hosts.json`, `~/s3env.sh`); steps in
[docs/DEPLOYMENT.md](docs/DEPLOYMENT.md#lab-session-on-the-ulpgc-pcs-wsl2-erased-at-shutdown).
PCs, topology and backup count of each lab session: [results/network/lab-pcs.md](results/network/lab-pcs.md).

See [docs/DATA_INTEGRITY.md](docs/DATA_INTEGRITY.md) for the before/during/after checks,
reference verification and node-by-task matrix. The scripts use Python 3.10+ with no external packages.
Use [scripts/chaos/README.md](scripts/chaos/README.md) for continuous availability evidence.
Laboratory results belong in [results/integrity/](results/integrity/).

The final unlisted demonstration video link will be added after recording.

## Continuous integration

GitHub Actions (`.github/workflows/ci.yml`) runs `mvn verify` and the Python helper tests on every
pull request and on `main`. Merge only green pull requests.
