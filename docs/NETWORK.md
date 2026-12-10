# Network: local mode and the laboratory PCs

## 1. Local mode (one machine, development only)

Every worker runs on one machine, on different ports, and forms one Hazelcast cluster through
`127.0.0.1`. Use it to develop and test #2–#8; **never report its numbers as cluster results**
(brief §2.1: several processes on one computer are not a deployment across machines).

```bash
mvn -q package -DskipTests
scripts/run-local.sh          # 3 workers, roles from deploy/local/local.env
scripts/status-local.sh       # readiness, roles, members seen by each worker
scripts/stop-local.sh
```

Logs: `~/s3-local/logs/worker-<i>.log` (one JSON object per line). Change the number of workers
or their roles by editing `WORKER_ROLES_LIST` in `deploy/local/local.env`.

Moving to the laboratory PCs changes only configuration (§3): `HZ_MEMBERS`, `ADVERTISE_HOST`,
`SERVER_BIND` and the Consul join address (#6). No code changes.

## 2. The laboratory PCs

The cluster runs on the **laboratory PCs**. Official measurements (#8), chaos tests (#7) and the
video are recorded there. Measured PCs and environment: `results/network/lab-pcs.md`; first
5-node cluster and node stop/rejoin (10 Dec 2026): `results/network/2026-12-10-spike.txt`.

Before the first session, find out and write in `results/network/lab-pcs.md`:

- how many PCs can be used at the same time (N), their host names and IPv4 addresses;
- operating system and whether Java 17, Python 3, curl, nginx, Consul and Consul Template can be
  installed or run from the user folder (no administrator rights may be available: then use the
  binaries unpacked in the home folder, see #6);
- whether the PCs are on the same LAN and the ports below are open between them (lab firewalls
  often block inbound connections);
- whether the clocks are synchronised (NTP).

Ports to open between the PCs (TCP): `5701-5720` Hazelcast, `7100-7199` workers, `8300-8302`
and `8500` Consul (#6), `8080` gateway (#6), mirror port (#3).

If a lab PC runs Windows with WSL2, WSL must use mirrored networking (`networkingMode=mirrored` in
`%UserProfile%\.wslconfig`, then `wsl --shutdown`), otherwise other machines cannot connect to it;
running Java directly on Windows also works.

## 3. Network spike (#1, on the lab PCs)

Goal: prove that the lab PCs form one cluster before building on them. Replace the addresses with
the real ones (`ip addr` / `ipconfig`); with more than two PCs list them all in `HZ_MEMBERS`.

On lab PC 1 (`10.0.0.11` in this example):

```bash
NODE_ID=lab-pc-01 ADVERTISE_HOST=10.0.0.11 SERVER_PORT=7100 \
HZ_MEMBERS=10.0.0.11,10.0.0.12 WORKER_ROLES=crawl,index,search \
java -jar worker/target/worker.jar
```

On lab PC 2 (`10.0.0.12`): same command with `NODE_ID=lab-pc-02` and `ADVERTISE_HOST=10.0.0.12`.

From any PC:

```bash
scripts/check-cluster.sh 10.0.0.11:7100 10.0.0.12:7100
```

Pass criteria, written to `results/network/<date>-spike.txt` with the command output:

- every worker `ready=200`, `safe=True` and `members=N`, same member list on all;
- `clock_offset_ms` within ±500 ms;
- stopping one worker (Ctrl+C) → the others log `cluster member left` and stay ready;
  restarting it → `cluster member joined`.

If it fails: check that the PCs can ping each other, that the ports above are open, and that
`HZ_MEMBERS` lists the LAN addresses (not `127.0.0.1`).
