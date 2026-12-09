# Resource monitor development runs

## 20261208T172850.840813Z-local

This is a 60-second design B smoke run on one Windows 11 PC using Ubuntu/WSL2
(Linux kernel 6.6.87.2) with an empty index. `run.json` records that the monitor
source had uncommitted changes. The raw run directory must accompany this note.

The monitor ended with `completed=true`, no reported error, 58 node samples,
580 process samples, 62 NetHogs frames and 497 process-network rows. It observed
three worker JVMs, a Consul agent, Consul Template, the gateway supervisor,
nginx master and child, and the monitor/NetHogs. The host and process views are
those of the WSL VM. `nethogs.log` contained no interface-open or dispatch error.

Both `lo` and `eth0` had 58 interface rows. Worker and nginx network rows have
nonzero reported sent bytes. Nearly all per-process receive values were zero;
NetHogs also left traffic unattributed. Thus this run establishes that the
collector and TCP/UDP capture worked, but does **not** validate precise
per-process RX attribution or provide official lab-PC resource results.
`nethogs.log` is retained solely as evidence of this functional monitor check;
its local measurements must not be used in the report. The comparison in #8
requires new measurements for both designs on the lab PCs.
