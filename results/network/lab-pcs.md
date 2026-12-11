# Laboratory PCs (ULPGC, 10 Dec 2026)

Measured on each PC on 10 Dec 2026 (inside WSL2: `hostname`, `ip -4 addr`, `nproc`, `free -h`,
`/etc/os-release`, `java -version`). CPU model of lab-pc-73 (`lscpu` in WSL, recorded by
`bench-compare.sh` in `results/bench/lab-5pc/B/client-host.txt`): Intel Core i7-9700 @ 3.00 GHz.
The other PCs were not checked one by one. Windows host RAM: to be added (PowerShell
`Get-CimInstance Win32_ComputerSystem`).

| Node id | Host name | IPv4 (LAN) | vCPUs (WSL) | RAM visible to WSL | OS (worker) | Java |
|---|---|---|---|---|---|---|
| lab-pc-69 | PC-1405 | 10.22.146.69 | 8 | 7.7 GiB | Ubuntu 24.04.4 LTS on WSL2 (kernel 6.6.87.2) | Eclipse Temurin 17.0.21.1 |
| lab-pc-70 | PC-1406 | 10.22.146.70 | 8 | 7.7 GiB | Ubuntu 24.04.4 LTS on WSL2 | Eclipse Temurin 17.0.21.1 |
| lab-pc-71 | PC-1407 | 10.22.146.71 | 8 | 7.7 GiB | Ubuntu 24.04.4 LTS on WSL2 | Eclipse Temurin 17.0.21.1 |
| lab-pc-72 | PC-1408 | 10.22.146.72 | 8 | 7.7 GiB | Ubuntu 24.04.4 LTS on WSL2 | Eclipse Temurin 17.0.21.1 |
| lab-pc-73 | PC-1409 | 10.22.146.73 | 8 | 7.7 GiB | Ubuntu 24.04.4 LTS on WSL2 | Eclipse Temurin 17.0.21.1 |

## Environment

- Host OS: Windows 11 (build 26200). Workers run in WSL2 (`Ubuntu-24.04`), one worker per PC.
- Network: same LAN `10.22.146.0/24`; round-trip times 15–71 ms measured by `check-cluster.sh`.
- WSL2 networking: **mirrored** (`%UserProfile%\.wslconfig` with `[wsl2] networkingMode=mirrored`,
  then `wsl --shutdown`), so each worker is reachable on the PC's LAN address. With the default
  NAT mode WSL had a private `172.18.x.x` address not reachable from the other PCs.
- Firewall: the WSL Hyper-V firewall reports `DefaultInboundAction: Block`, but inbound
  connections to WSL were accepted (host policy merge): an HTTP test on port 7101 and the
  Hazelcast cluster on 5701 worked between all five PCs without administrator changes.
- No administrator rights (`sudo` asks for a password). Java installed in the user folder
  (`~/.local/opt/temurin-17`, Adoptium tarball, SHA-256 checked). conda (miniconda) exists but
  failed to install packages (`database is locked`). nginx, Consul and Consul Template are not
  installed system-wide: they run as user-folder binaries (see "Software set-up" below).
- Maven exists only on the Windows side; the jars are built on a laptop (`mvn package`) and copied
  to the PCs (same commit on every PC).
- Internet access works (GitHub, Adoptium). The corpus mirror (tier 1000) is copied to the PCs.
- Clocks: offsets measured by `check-cluster.sh` within −141 / +237 ms of the client PC (limit
  ±500 ms).
- The PCs seem to be reset between sessions (the Docker WSL disk of a previous user was missing):
  `.wslconfig`, Java and the repository may have to be set up again at every session.

## Software set-up used on 10 Dec (no administrator rights)

Everything lives in the user folder of the lab account, on every PC:

| Component | Version | Location | How |
|---|---|---|---|
| Java | Temurin 17.0.21.1 | `~/.local/opt/temurin-17` | Adoptium tarball, SHA-256 checked |
| Consul | 1.21.5 | `~/.local/share/pie-stage3/bin/consul` | HashiCorp zip, SHA-256 checked |
| Consul Template | not recorded | `~/.local/share/pie-stage3/bin/consul-template` | HashiCorp zip |
| nginx | 1.31.11 | `~/nginx-env` (micromamba environment) | wrapper script in `~/.local/share/pie-stage3/bin/nginx` |

- Consul 2.x was tried first; the cluster uses 1.21.5, the version tested by `deploy.py`. All
  nodes must run the same version.
- nginx from conda-forge is a wrapper that `exec`s `../sbin/nginx`, so a symlink does not work;
  the wrapper is `printf '#!/bin/sh\nexec %s/nginx-env/sbin/nginx "$@"\n' "$HOME"` (+ `chmod +x`).
  This nginx build uses `var/tmp/nginx/*` under the prefix as default temp paths, so the gateway
  template must set every `*_temp_path` (#6).
- `~/hosts.json` (same on every PC; first key = gateway and mirror PC, first three keys = Consul
  servers): `{"lab-pc-73": "10.22.146.73", "lab-pc-69": "10.22.146.69", "lab-pc-70":
  "10.22.146.70", "lab-pc-71": "10.22.146.71", "lab-pc-72": "10.22.146.72"}`.
- Before `deploy.py start`: `export CRAWL_SOURCE_URL=http://10.22.146.73:8081` (corpus mirror on
  lab-pc-73, `MIRROR_ROOT=~/mirror bash scripts/mirror.sh start`).
- WSL ephemeral port range is `56905 61000` (about 4,000 ports): relevant for the gateway, which
  opens one upstream connection per request (see `results/lab/2026-12-10-design-B.md`).

## Start order observed in the lab

A worker registers itself in the local Consul agent once, at start-up
(`ConsulRegistration`, no retry). If the agent has no leader yet the request times out
(`HttpTimeoutException`) and the worker exits with `worker failed to start`. After a full restart
of the five PCs this happened every time. Procedure that worked:

1. `deploy.py stop` on every PC (design B keeps the index in memory: the cluster starts empty).
2. `deploy.py start` on the three Consul servers (lab-pc-73, -69, -70), then on the others.
3. `check-cluster.sh` from lab-pc-73; on every PC still `DOWN`, run `deploy.py stop` and
   `deploy.py start` again (Consul now has a leader). On a Consul server PC it may take two tries.
4. `deploy.py gateway-start` on lab-pc-73.

## Second PC set (11 Dec 2026)

On 11 Dec the cluster ran on five other PCs of the same laboratory. The PCs were clean (no
`.wslconfig`, no Java, no repository), so the set-up above was repeated on each of them.

| Node id | Host name | IPv4 (LAN) | Role |
|---|---|---|---|
| lab-pc-109 | PC-1509 | 10.22.146.109 | gateway, corpus mirror, load client, Consul server, worker |
| lab-pc-108 | PC-1508 | 10.22.146.108 | Consul server, worker |
| lab-pc-107 | PC-1507 | 10.22.146.107 | Consul server, worker |
| lab-pc-106 | not recorded | 10.22.146.106 | Consul client, worker |
| lab-pc-105 | PC-1505 | 10.22.146.105 | Consul client, worker (node-loss target) |

- Hardware and software, checked on each PC: Intel Core i7-9700 @ 3.00 GHz (8 cores, 8 threads),
  15.9 GB RAM on Windows, 8 vCPUs and 7.7 GiB visible to WSL, Windows 11 build 26200, Ubuntu
  24.04.4 LTS on WSL2 (kernel 6.6.87.2), Temurin 17.0.21.1, Consul 1.21.5, Consul Template
  0.43.1, nginx 1.31.11. Same hardware as the 10 Dec set.
- `~/hosts.json`: `{"lab-pc-109": "10.22.146.109", "lab-pc-108": "10.22.146.108",
  "lab-pc-107": "10.22.146.107", "lab-pc-106": "10.22.146.106", "lab-pc-105": "10.22.146.105"}`;
  `CRAWL_SOURCE_URL=http://10.22.146.109:8081`.
- Maven is not available in WSL: `worker.jar` and `bench-client.jar` are the lab-kit jars built
  from `edd3b60` (`worker.jar` 41,061,412 bytes, SHA-256 `f3cc545f6f89c902...2ca1`, the same on all
  five PCs).
- nginx installed with micromamba (`~/bin/micromamba create -p ~/nginx-env -c conda-forge nginx`)
  because conda failed again.
- Clock offsets reported by `check-cluster.sh` (relative to lab-pc-109) went up to −738 ms
  (lab-pc-108) and −614 ms (lab-pc-105), above the ±500 ms target; without administrator rights
  they could not be corrected. Timings in the chaos runs use lab-pc-109 as the reference clock.
- `deploy.py stop` on the gateway node also stops the gateway: run `deploy.py gateway-start`
  again after any stop/start on lab-pc-109.
- The start-order problem described below happened again for design B (lab-pc-109, lab-pc-108)
  and design A (lab-pc-109, lab-pc-108); the same stop/start procedure fixed it.
  Evidence: `results/network/2026-12-11-deploy-B.txt` (the design A evidence file was lost, see below).
- The lab PCs erase everything at shutdown. On 11 Dec they were switched off at about 17:55 before
  the raw files of the design B node-loss runs, the design A deploy evidence and the design A
  benchmark (still running) had been copied off lab-pc-109. Only what had been copied before is
  in the repository; the node-loss values in `results/lab/2026-12-11-chaos-B-fix.md` were recorded
  from the terminal output during the runs. From now on every archive is copied off the PCs right
  after each step.
