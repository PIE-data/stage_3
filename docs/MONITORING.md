# Resource monitoring

Issue #6 supplies CSV evidence for the design A/B experiments in #8 and faults in
#7. `scripts/monitor.sh` now calls the included `monitor.py`; the old wrapper
referenced the absent Stage 2 deployment manager. The collector retains Stage 2's
`/proc` CPU/RSS calculations and adds process lifetime tracking and network data.
It uses Python's standard library and runs on Linux, including Ubuntu/WSL.

## Run

Install NetHogs on each Linux/WSL node (Ubuntu: `sudo apt-get install nethogs`).
Version 0.8.7 or newer must provide `-C`, which enables TCP **and UDP** accounting.
Run the following from the repository root while the services are running:

```bash
python3 scripts/test-monitor.py
sudo bash scripts/monitor.sh --design B --node-id local --duration 30
```

The monitor runs in the foreground. Ctrl+C/SIGTERM stops the collector and its
NetHogs child; it does not stop application services. Output goes to a new
`results/monitoring/<UTC-run-id>-<node-id>/` directory. `--output PATH` selects a
different **new** directory; an existing directory is never overwritten. Files
created through sudo are returned to the invoking user's UID/GID.

The defaults sample CPU/RSS every second and capture all currently listed
interfaces, including loopback. `--interfaces lo,eth0` selects explicit interfaces
present in `/proc/net/dev`. `--interval 2` changes the sample period. NetHogs uses
integer seconds (the ceiling of that period, minimum one second).

The same command works on both physical machines with `--scope two-machine`, a
shared `--run-id`, and a distinct `--node-id` on each machine. Use the same design,
interval, interface policy and collector version in compared experiments. Start
both collectors before starting the workload. UTC is recorded for correlation;
rates use local monotonic elapsed time. Synchronize clocks before cross-node runs.

For a development check without capture privileges, explicitly use
`--network none`. It still records node interface counters, CPU and memory, but
produces **no per-process network measurements**. Its metadata and summary mark
this limitation; it is not a complete resource run for #6/#8.

## Processes

The collector discovers processes again on every sample:

- this repository's `worker/target/worker.jar` JVMs;
- Consul agents on this Linux host;
- Consul Template rendering this repository's gateway template;
- the gateway supervisor and nginx instances below `~/s3-gateway/`, including
  children created by reloads (`--gateway-root` overrides that location);
- the monitor itself and its NetHogs child, to expose measurement overhead.

Use repeatable `--pid mirror=1234` arguments to include an additional process
such as the corpus mirror. Supply its actual PID from the deployment script.
Descendants are included. Explicit PID selection is tied to the process start
time, so a reused PID does not silently select an unrelated process. A restarted
explicitly selected service needs its new PID supplied to a new monitoring run.
Automatically discovered workers and gateway children are tracked across restarts.

Hazelcast is embedded in every worker JVM. Its CPU, memory and traffic are included
in that worker's measurements; counting it again would double-count the process.
The collector does not attempt to split CPU/RSS between roles inside one JVM.

## CSV contract

All CSVs include `run_id,node_id,design,scope,epoch_s,elapsed_s`. Bytes are bytes;
rates are bytes per second. An empty field means unavailable/undefined, not zero.

| File | Measures and interpretation |
|---|---|
| `host.csv` | `cpu_percent_all_cores` in 0–100; used/available/total memory in bytes. CPU busy excludes idle and iowait; guest ticks are not counted twice. Used memory is `MemTotal - MemAvailable`. |
| `processes.csv` | Component, PID, `start_ticks`, state, CPU, RSS and threads. `cpu_percent_one_core=100` means one logical CPU; a multithreaded worker can exceed 100. The first observation of a new process has no CPU delta. `alive=0` marks disappearance of a previously selected incarnation. |
| `interfaces.csv` | Per-interface RX/TX cumulative bytes, interval rates and drop counters from `/proc/net/dev`. An unavailable interface has `available=0`; counter resets produce blank rates. Loopback and physical-interface rows remain separate. |
| `process-network.csv` | NetHogs snapshot number, completeness flag, component, name, PID, UID, observed start time, attribution, cumulative reported RX/TX bytes and interval rates. `unattributed` retains traffic that NetHogs could not associate with a process; `other` retains other programs. |

`run.json` records the Linux/WSL kernel view, CPU count, intervals, selected
interfaces, NetHogs version/arguments, Git commit and monitor source hash.
`summary.json` records completion/error state, sample counts and components seen.
`nethogs.log` preserves the raw capture output, including diagnostics. No packet
payloads, process environments or full process command lines are recorded.

Under WSL, node CPU/memory describe the **Linux VM**, not all Windows processes or
the physical machine's total memory. Record the WSL allocation and physical
hardware separately when describing the two-machine environment. Network counters
are also the Linux interfaces, not an independent Windows host measurement.

RSS includes shared resident pages; summing process RSS can overcount shared
memory. Do not sum separate per-process peak values as a simultaneous node peak.
Interface bytes and NetHogs bytes have different accounting layers and attribution
rules; do not require their totals to match or sum them together. Virtual/bridge
interfaces can count the same traffic more than once, so report interfaces by name.

## Network quality and verification

NetHogs uses packet capture and `/proc` socket ownership. It requires root here
so that processes owned by other users, including nginx children, can be inspected.
No promiscuous mode is requested. TCP and UDP are enabled, including Consul's UDP
gossip. Short-lived sockets and exited processes can leave unattributed traffic.
Retain and report that traffic rather than distributing it among known processes.
Rows absent from a snapshot do not establish that the process used zero network.
In the first Ubuntu/WSL smoke run, NetHogs attributed worker and nginx TX but
almost all per-process RX fields were zero, while unidentified connection rows
were present. Treat per-process RX as **incomplete** for that environment; the
interface RX counters still reflect its Linux network interfaces. Validate
network attribution on both physical deployments before reporting per-process
network comparisons.

Byte totals are NetHogs's reported counters (its CLI uses floating-point output),
not exact application payload sizes. Process-network rates compare snapshots of
the same observed PID/start-time/name, with blank rates after a counter decrease.
The final frame may be incomplete on shutdown and is marked `complete=0`.
Capture arrival timestamps include pipe/scheduling delay; do not use them for
sub-millisecond event ordering. Inspect unknown traffic and capture diagnostics
before using measurements in a benchmark. Failure to open any selected interface,
unexpected capture termination or malformed process rows makes the run fail.

After the 30-second smoke run, confirm `completed=true`,
`process_network_enabled=true`, nonzero frame/sample counts and expected components
in `summary.json`. Generate search requests during the run, then inspect nonzero
worker/nginx traffic in the CSV and retain all files for review. Resource values
from this smoke run are functional evidence, not comparative benchmark results.

`test-monitor.py` verifies CPU units, PID reuse, counter resets, classification,
capture parsing/failure handling and CSV output using real Linux processes.
Its capture stream is a controlled fixture; actual NetHogs TCP/UDP capture must
also be checked on the deployment machines.

References: [Linux /proc documentation](https://www.kernel.org/doc/html/latest/filesystems/proc.html),
[NetHogs](https://github.com/raboof/nethogs),
[NetHogs 0.8.8 trace format](https://github.com/raboof/nethogs/blob/v0.8.8/src/cui.cpp).
