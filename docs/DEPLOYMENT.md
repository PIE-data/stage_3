# Deployment lifecycle for issue #6

`scripts/deploy.py` uses the existing worker lifecycle scripts. Designs A and B
share one launcher and differ by `--design` and `deploy/design-*/roles.json`.
The default role set gives each node crawl, index and search; add a node-name
key to either roles file to override the default worker list for that node.

## Local development

Build `worker/target/worker.jar` with `mvn -q package -DskipTests`. Stop any
manually started process on ports 8500, 8080, 7101, 7111 or 7121. From the
repository root:

```bash
python3 scripts/test-deploy.py
python3 scripts/deploy.py plan --mode local --design B
python3 scripts/deploy.py start --mode local --design B
python3 scripts/deploy.py status --mode local --design B
python3 scripts/deploy.py stop --mode local --design B
```

This mode starts one development Consul agent, three workers and the gateway on
loopback. Runtime data and logs are under `~/s3-cluster/local-b-andrea/` for
compatibility with the existing local scripts. Use `--design A` after stopping B.

## Lab PCs

Run the launcher with Python 3 on Linux on each laboratory PC: process identity
uses `/proc`, so native Windows PowerShell cannot run it. WSL2 is possible if
the lab PC has working LAN routing; check `docs/NETWORK.md` §2. All PCs need the
same repository commit, Java 17+, curl, Consul and the built worker JAR. The
gateway PC also needs nginx and Consul Template. Installation as administrator
is not required: unpack executable binaries into
`~/.local/share/pie-stage3/bin/` and add that directory (and the JDK `bin`
directory, if necessary) to `PATH` in the shell that runs these commands. The
launcher searches that home directory for Consul; the gateway does the same
for nginx and Consul Template. Build the JAR on a machine with Maven and copy
it with the repository to every PC if Maven is unavailable in the lab. Confirm
binaries run and that required shared libraries are present before the session.
Consult `docs/NETWORK.md` §2 for LAN reachability, clocks and ports. No service
binds to a privileged port.
Consul agents require TCP 8300 on server PCs, TCP/UDP 8301 between all PCs and
TCP 8500 for remote observers; worker HTTP uses TCP 7101 (and 7111, etc., when
roles configure more than one worker per PC). Hazelcast uses TCP 5701-5720.

Create **the same** untracked JSON file on each PC; use the actual LAN IPv4
addresses and keep the same key order. The first three keys become Consul
servers when N >= 3, and the first key is the default gateway PC. For N=1 or
N=2, only the first PC runs a Consul server.

```json
{
  "lab-pc-01": "10.20.30.11",
  "lab-pc-02": "10.20.30.12",
  "lab-pc-03": "10.20.30.13",
  "lab-pc-04": "10.20.30.14"
}
```

Save as `$HOME/hosts.json` on each PC. The addresses above are examples. The
launcher rejects duplicate, loopback and non-private addresses. Do not commit
site-specific addresses. Choose another gateway with `--gateway-node` on
**every** command if needed; it must be one of the JSON keys.

Use the **same** `--heap 2g` (or another measured value) for A and B in all
`start` commands. It sets the maximum heap **per worker**; the cluster default
is 2g and the local default is 512m. The generated `worker.env` and
`deployment.json` record the selected heap and topology for later experiments.
Check RAM capacity against the number of workers on each PC before choosing it.

On **each** PC, substitute its JSON key for `lab-pc-01` below and run
`start` once. The PCs can start in any order as long as Consul elects a leader
within the worker registration deadline. In cluster mode `start` launches the
local agent and workers and returns so the remaining PCs can start. Each worker
waits for a Consul leader and retries transient registration failures with
backoff, starting at 250 ms and capped at 5 s. The total deadline defaults to
120 s. For a slower startup, export a positive integer such as
`CONSUL_REGISTRATION_TIMEOUT_S=180` in the shell that runs `deploy.py start`.
The worker log shows retry reasons and the final registration outcome.

```bash
python3 scripts/deploy.py plan --mode cluster --design B --node lab-pc-01 --hosts "$HOME/hosts.json" --heap 2g
python3 scripts/deploy.py start --mode cluster --design B --node lab-pc-01 --hosts "$HOME/hosts.json" --heap 2g
python3 scripts/deploy.py status --mode cluster --design B --node lab-pc-01 --hosts "$HOME/hosts.json"
```

After all servers have started, verify a nonempty leader using
`curl -fsS http://127.0.0.1:8500/v1/status/leader` on the gateway PC. Verify
readiness and membership for **all** PCs using `scripts/check-cluster.sh` with
one `IPv4:7101` argument per node. Check that the passing Consul services include
the expected Search workers. For the example:

```bash
scripts/check-cluster.sh 10.20.30.11:7101 10.20.30.12:7101 10.20.30.13:7101 10.20.30.14:7101
curl -fsS 'http://127.0.0.1:8500/v1/health/service/pie-worker?passing=true&tag=search'
python3 scripts/deploy.py gateway-start --mode cluster --design B --node lab-pc-01 --hosts "$HOME/hosts.json"
curl -i 'http://127.0.0.1:8080/api/search?q=sea'
```

Run `gateway-start` on the selected gateway PC (use `--gateway-node` if it is
not the first key). It refuses to start without a live local Consul agent and a
leader; failure leaves the agent and workers running for diagnosis. On the
other PCs, `status` will show `gateway stopped` as expected. All PCs use
worker ports starting at 7101 and Hazelcast ports starting at 5701; `HZ_MEMBERS`
contains every address. Each Consul agent listens on port 8500 on the lab LAN,
so remote benchmark and chaos tools can query passing services. Restrict its
inbound access to trusted lab PCs. The public gateway listens on port 8080 on
the selected PC. That one gateway is a single point of failure: loss of its
host interrupts public search even if the remaining workers serve requests.
Do not treat a gateway-host outage as a tolerated worker fault in #7.

To stop, run this on every PC with its own node key (prefer gateway and client
PCs first, server PCs last):

```bash
python3 scripts/deploy.py stop --mode cluster --design B --node lab-pc-01 --hosts "$HOME/hosts.json"
```

Logs and data remain under `~/s3-cluster/cluster-b-<node>/`. Use `--design A`
after stopping B. Issue #3 supplies the corpus mirror. Real lab deployment,
readiness, failure recovery and results must be verified on the lab PCs before
claiming the cluster acceptance criteria are met.

## Lab session on the ULPGC PCs (WSL2, erased at shutdown)

The laboratory PCs run Windows 11 with WSL2 (`Ubuntu-24.04`), give no administrator rights and
erase the user data at shutdown, so the whole set-up is repeated at the start of every session.
Versions used in the lab: Temurin 17.0.21.1, Consul 1.21.5, Consul Template 0.43.1, nginx
1.31.11 (conda-forge, via micromamba), the Python 3 of Ubuntu 24.04, Hazelcast 5.5.0 and SQLite JDBC
3.46.1.0 (from `pom.xml`). Maven is not available in WSL: `worker.jar` and `bench-client.jar` are
built on a laptop and brought as a lab kit (with `corpus-tier1000.tar.gz` for the mirror).
PCs, addresses and problems seen: `results/network/lab-pcs.md`.

1. On every PC, in WSL (`wsl -d Ubuntu-24.04`), with the cluster addresses, gateway first:

   ```bash
   # gateway PC (lab kit downloaded as a zip on Windows):
   curl -fsSL https://raw.githubusercontent.com/PIE-data/stage_3/main/scripts/lab-setup.sh | \
     HOSTS="IP1 IP2 IP3 IP4 IP5" LABKIT=/mnt/c/Users/<user>/Downloads/<lab-kit>.zip bash
   # then, on the gateway, serve the jars:  cd ~/labkit && python3 -m http.server 8090
   # other PCs (jars from the gateway):
   curl -fsSL https://raw.githubusercontent.com/PIE-data/stage_3/main/scripts/lab-setup.sh | \
     HOSTS="IP1 IP2 IP3 IP4 IP5" bash
   ```

   The script sets mirrored WSL networking (if missing it writes `.wslconfig` and asks for
   `wsl --shutdown`), installs Java, Consul, Consul Template and (gateway) nginx in the user
   folder with checksum checks, checks out the repository, copies the jars, writes `~/hosts.json`
   (keys `lab-pc-<last octet>`) and `~/s3env.sh`, and fills the corpus mirror on the gateway.
2. In every new terminal: `source ~/s3env.sh` (sets `JAVA_HOME`, `PATH`, `CRAWL_SOURCE_URL`,
   `NODE`, `IP`, `GW`). Then deploy as above with `--node "$NODE"` on every PC and check the
   leader, worker readiness and passing Consul services. On the gateway: `MIRROR_ROOT=~/mirror bash
   scripts/mirror.sh start` and `deploy.py gateway-start`. `deploy.py stop` on the gateway PC also
   stops the gateway: run `gateway-start` again after it.
3. Evidence: on every PC `python3 -m http.server 8091 --directory ~/s3-cluster`; on the gateway
   `scripts/lab-collect.sh logs|monitor|pack ...` gathers worker logs, `/status` and
   `scripts/monitor.py` output (written with `--output ~/s3-cluster/monitor/<run id>`), and packs
   an archive. Copy every archive off the PCs right after each step.
