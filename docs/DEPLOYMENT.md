# Deployment lifecycle for issue #6

`scripts/deploy.py` uses the existing `scripts/run-local.sh`, `stop-local.sh`
and `status-local.sh` worker lifecycle with a generated configuration. Both
designs use the same commands and the same Java artifact. The difference is
`--design A` or `--design B` and the role configuration under `deploy/design-a/`
or `deploy/design-b/`. Every machine has crawl, index and search by default;
the role lists may be divided among more workers without editing Java.

## Local development

Build `worker/target/worker.jar`. Stop any manually started Consul, gateway and
workers using ports 8500, 8080 and 7101/7111/7121. From the repository root:

```bash
python3 scripts/test-deploy.py
python3 scripts/deploy.py plan --mode local --design B
python3 scripts/deploy.py start --mode local --design B
python3 scripts/deploy.py status --mode local --design B
python3 scripts/deploy.py stop --mode local --design B
```

`plan` is read-only and shows the worker configuration. `start` launches one
Consul development agent, three configured workers, Consul Template and nginx.
It checks port availability before touching services; worker readiness and
gateway startup are checked before reporting success. `stop` signals the
gateway supervisor first, then workers and the agent. Runtime data and logs
stay under `~/s3-cluster/local-b-andrea/`. Use `--design A` for the other design;
do not run A and B simultaneously on the same ports. Design A's indexing and
search are only functional when issue #4 has been integrated.

## Two machines

Each PC needs Ubuntu/WSL with working LAN connectivity, Java 17+, the same repo
commit, Consul on both, and nginx/Consul Template on Andrea's PC. Verify that
WSL can bind and accept traffic on the PC's LAN IPv4 address before running.
Create an untracked JSON file on each computer with the **actual** addresses:

```json
{"andrea":"192.168.10.11","ivan":"192.168.10.12"}
```

The addresses above are an example, not values to copy into a live deployment.
Supply the real path to the same content on both PCs. The script refuses
missing, duplicate, public, loopback and link-local addresses. Do not commit
private deployment-specific host files or modify the source to change hosts.

```bash
python3 scripts/deploy.py plan --mode two-machine --design B --node andrea --hosts "$HOME/hosts.json"
python3 scripts/deploy.py start --mode two-machine --design B --node andrea --hosts "$HOME/hosts.json"
python3 scripts/deploy.py start --mode two-machine --design B --node ivan --hosts "$HOME/hosts.json"
scripts/check-cluster.sh ANDREA_IPV4:7101 IVAN_IPV4:7201
```

Run the relevant `start` command on its named PC. Andrea runs a single-server
Consul agent and the public gateway; Ivan joins with a Consul client agent.
The client listens on its own localhost:8500 for worker registration. The two
workers bind their HTTP API to all interfaces, advertise their own LAN IPv4,
and use both addresses for Hazelcast discovery. Their ports are 7101 and 7201;
Hazelcast uses 5701 and up to 20 ports if more workers are configured. The
gateway listens on Andrea's port 8080. The cluster name is design-specific.
Support services live on Andrea's PC; loss of that machine also loses the
single gateway and Consul server, as documented in `docs/ARCHITECTURE.md`.

Run `status --mode two-machine --design B --node andrea` and the corresponding
Ivan command on their respective PCs. Shutdown order: `stop` on Ivan, then
`stop` on Andrea, with the same mode/design/node and no hosts file needed.
The worker scripts leave their logs and local data under
`~/s3-cluster/two-machine-b-<node>/`. Run design A with `--design A` after
stopping B. The corpus mirror belongs to issue #3 and must be started by its
owner's deployment instructions; before that merge, crawl can remain a
placeholder. This launcher does not claim that two-machine tests have passed.

Workers start without waiting for readiness on a single physical machine.
Check both machines after they have joined, with `scripts/check-cluster.sh` and
passing Consul health checks. If startup fails, the script stops its own
processes and retains logs. Ports already in use are rejected before startup.
The generated shell configuration is under each runtime directory; the shared
host file is the only machine-specific input.
