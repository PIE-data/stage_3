# Network: local mode and the two machines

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

Moving to two machines changes only configuration (§3): `HZ_MEMBERS`, `ADVERTISE_HOST`,
`SERVER_BIND` and the Consul join address (#6). No code changes.

## 2. Preparing each laptop (Windows + WSL2)

WSL2 in its default **NAT** mode cannot receive connections from another computer, so Hazelcast,
Consul and the gateway would not see each other. Use one of these:

**Option A (preferred) — WSL mirrored networking** (Windows 11 22H2 or later):

1. In `%UserProfile%\.wslconfig`:
   ```ini
   [wsl2]
   networkingMode=mirrored
   ```
2. `wsl --shutdown`, then reopen WSL. `ip addr` in WSL now shows the Windows LAN address.
3. Allow inbound connections to WSL (PowerShell as administrator):
   ```powershell
   Set-NetFirewallHyperVVMSetting -Name '{40E0AC32-46A5-438A-A0B2-2B479E8F2E90}' -DefaultInboundAction Allow
   ```

**Option B — run Java natively on Windows** (`java -jar worker.jar` from PowerShell) and open the
ports in Windows Defender Firewall.

Ports to allow (TCP): `5701-5720` Hazelcast, `7100-7199` workers, `8500`, `8300-8302` Consul (#6),
`8080` gateway (#6), mirror port (#3).

Network: both laptops on the same LAN **without client isolation**. University Wi-Fi usually
isolates clients; use a phone hotspot or a small router. Record which one in the report.

Clocks: both machines NTP-synchronised (Windows: `w32tm /resync`; WSL follows Windows). Leases
(COORDINATION.md §3.2) and fault timelines depend on it.

## 3. Network spike (#1, both laptops)

Goal: prove the two laptops form one cluster before building on it. Replace the addresses with the
real ones (`ip addr` / `ipconfig`).

On Andrea's laptop (`192.168.1.10`):

```bash
NODE_ID=laptop-andrea ADVERTISE_HOST=192.168.1.10 SERVER_PORT=7100 \
HZ_MEMBERS=192.168.1.10,192.168.1.11 WORKER_ROLES=crawl,index,search \
java -jar worker/target/worker.jar
```

On Ivan's laptop (`192.168.1.11`): same command with `NODE_ID=laptop-ivan` and
`ADVERTISE_HOST=192.168.1.11`.

From either laptop:

```bash
scripts/check-cluster.sh 192.168.1.10:7100 192.168.1.11:7100
```

Pass criteria, written to `results/network/<date>-spike.txt` with the command output:

- both workers `ready=200` and `members=2`, same member list on both;
- `clock_offset_ms` within ±500 ms;
- stopping one worker (Ctrl+C) → the other logs `cluster member left` and stays ready;
  restarting it → `cluster member joined`.

If it fails: check `ip addr` in WSL (mirrored?), the firewall rule, that the two laptops can ping
each other, and that `HZ_MEMBERS` lists the addresses (not `127.0.0.1`).
