# Laboratory PCs (ULPGC, 10 Dec 2026)

Measured on each PC on 10 Dec 2026 (inside WSL2: `hostname`, `ip -4 addr`, `nproc`, `free -h`,
`/etc/os-release`, `java -version`). Windows host RAM and CPU model: to be added (PowerShell
`Get-CimInstance Win32_ComputerSystem / Win32_Processor`).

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
  installed: to be provided as user-folder binaries for #6.
- Maven exists only on the Windows side; the jars are built on a laptop (`mvn package`) and copied
  to the PCs (same commit on every PC).
- Internet access works (GitHub, Adoptium). The corpus mirror (tier 1000) is copied to the PCs.
- Clocks: offsets measured by `check-cluster.sh` within −141 / +237 ms of the client PC (limit
  ±500 ms).
- The PCs seem to be reset between sessions (the Docker WSL disk of a previous user was missing):
  `.wslconfig`, Java and the repository may have to be set up again at every session.
