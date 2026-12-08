#!/usr/bin/env python3
"""Record Linux/WSL node and process resources, including TCP/UDP attribution."""

import argparse
from contextlib import ExitStack
import csv
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import pwd
import queue
import re
import shutil
import signal
import subprocess
import sys
import threading
import time


ROOT = Path(__file__).resolve().parents[1]
PROC = Path("/proc")
CLOCK_TICKS = os.sysconf("SC_CLK_TCK")
PAGE_SIZE = os.sysconf("SC_PAGE_SIZE")
BASE = ["run_id", "node_id", "design", "scope", "epoch_s", "elapsed_s"]


def proc_stat(text):
    # A Linux comm can contain spaces and parentheses; fields start after its last ')'.
    fields = text.rsplit(")", 1)[1].split()
    return {"state": fields[0], "ppid": int(fields[1]),
            "ticks": int(fields[11]) + int(fields[12]), "threads": int(fields[17]),
            "start_ticks": int(fields[19]), "rss_bytes": int(fields[21]) * PAGE_SIZE}


def host_stat(proc=PROC):
    ticks = list(map(int, (proc / "stat").read_text().splitlines()[0].split()[1:9]))
    mem = {}
    for line in (proc / "meminfo").read_text().splitlines():
        key, value = line.split(":", 1)
        mem[key] = int(value.split()[0]) * 1024
    return {"ticks": sum(ticks), "idle_ticks": ticks[3] + ticks[4],
            "memory_total_bytes": mem["MemTotal"], "memory_used_bytes": mem["MemTotal"] - mem["MemAvailable"],
            "memory_available_bytes": mem["MemAvailable"]}


def network_stat(text):
    interfaces = {}
    for line in text.splitlines()[2:]:
        name, values = line.rsplit(":", 1)
        values = list(map(int, values.split()))
        interfaces[name.strip()] = {"rx_bytes": values[0], "tx_bytes": values[8],
                                    "rx_drops": values[3], "tx_drops": values[11]}
    return interfaces


def cpu_percent(current, previous, elapsed, ticks=CLOCK_TICKS):
    if not previous or current["start_ticks"] != previous["start_ticks"] or elapsed <= 0:
        return None
    delta = current["ticks"] - previous["ticks"]
    return 100 * delta / ticks / elapsed if delta >= 0 else None


def rate(current, previous, elapsed):
    if previous is None or elapsed <= 0 or current < previous:
        return None
    return (current - previous) / elapsed


def processes():
    result = {}
    for entry in PROC.iterdir():
        if not entry.name.isdigit():
            continue
        try:
            info = proc_stat((entry / "stat").read_text())
            info["argv"] = (entry / "cmdline").read_bytes().decode(errors="replace").rstrip("\0").split("\0")
            result[int(entry.name)] = info
        except (OSError, ValueError, IndexError):
            # A process may disappear between listing /proc and reading its files.
            continue
    return result


def local_path(pid, path):
    value = Path(path)
    if not value.is_absolute():
        value = (PROC / str(pid) / "cwd").resolve() / value
    return value.resolve()


def classify(pid, info, gateway_root):
    argv = info["argv"]
    command = " ".join(argv)
    name = Path(argv[0]).name
    if "-jar" in argv:
        pos = argv.index("-jar") + 1
        if pos < len(argv) and local_path(pid, argv[pos]) == ROOT / "worker/target/worker.jar":
            return "worker"
    if name == "consul" and "agent" in argv:
        return "consul"
    if name == "consul-template" and str(ROOT / "deploy/gateway/nginx.ctmpl") in command:
        return "consul-template"
    if "nginx" in argv[0] and str(gateway_root) + "/" in command:
        return "nginx"
    if any(arg.endswith("gateway.py") and local_path(pid, arg) == ROOT / "scripts/gateway.py"
           for arg in argv[1:]):
        return "gateway-supervisor"
    return None


def selected_processes(all_processes, gateway_root, explicit):
    selected = {}
    for pid, info in all_processes.items():
        component = explicit.get((pid, info["start_ticks"])) or classify(pid, info, gateway_root)
        if component:
            selected[pid] = {**info, "component": component}
    # nginx reloads create new children; discover descendants on every interval.
    changed = True
    while changed:
        changed = False
        for pid, info in all_processes.items():
            if pid not in selected and info["ppid"] in selected:
                parent = selected[info["ppid"]]["component"]
                selected[pid] = {**info, "component": parent if parent != "nginx" else "nginx-worker"}
                changed = True
    return selected


def nethogs_row(line):
    fields = line.rstrip().rsplit("\t", 2)
    if len(fields) != 3:
        return None
    match = re.fullmatch(r"(.*)/(\d+)/(\d+)", fields[0])
    if not match:
        raise ValueError("Unrecognised NetHogs process row")
    sent, received = float(fields[1]), float(fields[2])
    if not all(math.isfinite(value) and value >= 0 for value in (sent, received)):
        raise ValueError("Invalid NetHogs byte counter")
    return {"process_name": match[1], "pid": int(match[2]), "uid": int(match[3]),
            "tx_reported_bytes": sent, "rx_reported_bytes": received}


class Capture:
    def __init__(self, command, raw_file):
        self.frames = queue.Queue()
        self.error = None
        self.process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                        text=True, encoding="utf-8", errors="replace", bufsize=1,
                                        env={**os.environ, "LC_ALL": "C"}, start_new_session=True)
        self.thread = threading.Thread(target=self.read, args=(raw_file,), daemon=True)
        self.thread.start()

    def read(self, raw_file):
        frame = None
        try:
            for line in self.process.stdout:
                raw_file.write(line)
                raw_file.flush()
                if "Error opening handler for device" in line or "Error dispatching for device" in line:
                    self.error = line.strip()
                if line.strip() == "Refreshing:":
                    if frame is not None:
                        frame["complete"] = True
                        self.frames.put(frame)
                    frame = {"monotonic": time.monotonic(), "epoch_s": time.time(), "rows": []}
                elif frame is not None:
                    row = nethogs_row(line)
                    if row is not None:
                        # Bind attribution to the process incarnation at observation time.
                        try:
                            row["start_ticks"] = proc_stat((PROC / str(row["pid"]) / "stat").read_text())["start_ticks"]
                        except (OSError, ValueError, IndexError):
                            row["start_ticks"] = None
                        frame["rows"].append(row)
        except Exception as error:
            self.error = str(error)
        finally:
            if frame is not None:
                frame["complete"] = False
                self.frames.put(frame)
            self.process.stdout.close()

    def close(self):
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGINT)
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
        self.thread.join(timeout=5)
        if self.thread.is_alive():
            raise RuntimeError("Network capture reader did not stop")


def user_home():
    return Path(pwd.getpwuid(int(os.environ.get("SUDO_UID", os.getuid()))).pw_dir)


def give_to_user(path):
    if os.geteuid() == 0 and "SUDO_UID" in os.environ:
        os.chown(path, int(os.environ["SUDO_UID"]), int(os.environ["SUDO_GID"]))


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")
    give_to_user(path)


def source_commit():
    command = ["git", "-c", "safe.directory=" + str(ROOT), "-C", str(ROOT)]
    try:
        commit = subprocess.check_output(command + ["rev-parse", "HEAD"], stderr=subprocess.DEVNULL).decode().strip()
        dirty = bool(subprocess.check_output(command + ["status", "--porcelain", "--untracked-files=no"]))
        return {"commit": commit, "tracked_changes": dirty,
                "monitor_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
    except (OSError, subprocess.CalledProcessError):
        return {"commit": None}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--design", choices=("A", "B"), required=True)
    parser.add_argument("--node-id", required=True)
    parser.add_argument("--scope", choices=("local", "two-machine"), default="local")
    parser.add_argument("--run-id", help="Use the same experiment ID on both machines")
    parser.add_argument("--duration", type=float, default=0, help="Seconds; zero runs until Ctrl+C")
    parser.add_argument("--interval", type=float, default=1)
    parser.add_argument("--interfaces", help="Comma-separated interfaces; default: all, including loopback")
    parser.add_argument("--network", choices=("nethogs", "none"), default="nethogs",
                        help="none is an explicitly incomplete development check")
    parser.add_argument("--pid", action="append", default=[], metavar="NAME=PID",
                        help="Also monitor a mirror or another support process and its descendants")
    parser.add_argument("--gateway-root", type=Path, default=user_home() / "s3-gateway")
    parser.add_argument("--output", type=Path, help="New output directory; existing paths are rejected")
    args = parser.parse_args()
    if sys.platform != "linux":
        parser.error("Run this monitor in Linux or Ubuntu/WSL")
    if not math.isfinite(args.interval) or args.interval < 0.1 or not math.isfinite(args.duration) or args.duration < 0:
        parser.error("interval must be finite and >= 0.1; duration must be finite and >= 0")
    run_id = args.run_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    if not all(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", value) for value in (run_id, args.node_id)):
        parser.error("run-id and node-id may contain letters, digits, dot, underscore and dash")
    if args.scope == "two-machine" and not args.run_id:
        parser.error("two-machine mode requires a shared --run-id")
    interfaces = sorted(network_stat((PROC / "net/dev").read_text()))
    if args.interfaces:
        requested = args.interfaces.split(",")
        if len(set(requested)) != len(requested) or not set(requested) <= set(interfaces):
            parser.error("interfaces must be unique names present in /proc/net/dev")
        interfaces = requested
    command = None
    nethogs_version = None
    capture_interval = max(1, math.ceil(args.interval))
    if args.network == "nethogs":
        if os.geteuid() != 0:
            parser.error("Process network accounting requires sudo; use sudo bash scripts/monitor.sh ...")
        executable = shutil.which("nethogs")
        if not executable:
            parser.error("Install NetHogs first: sudo apt-get install nethogs")
        help_text = subprocess.run([executable, "-h"], capture_output=True, text=True, timeout=5)
        if "-C" not in help_text.stdout + help_text.stderr:
            parser.error("NetHogs must support -C (TCP and UDP); version 0.8.7 or newer")
        version = subprocess.run([executable, "-V"], capture_output=True, text=True, timeout=5, check=True)
        nethogs_version = (version.stdout + version.stderr).strip()
        command = [executable, "-t", "-C", "-v", "2", "-d", str(capture_interval), "-a", *interfaces]
    explicit = {(os.getpid(), proc_stat((PROC / "self/stat").read_text())["start_ticks"]): "monitor"}
    for value in args.pid:
        try:
            name, number = value.rsplit("=", 1)
            pid = int(number)
            if not name or pid <= 0:
                raise ValueError()
            explicit[(pid, proc_stat((PROC / str(pid) / "stat").read_text())["start_ticks"])] = name
        except (ValueError, OSError, IndexError):
            parser.error("--pid must be NAME=PID for an existing process")
    output = (args.output or ROOT / "results/monitoring" / (run_id + "-" + args.node_id)).resolve()
    missing = []
    parent = output.parent
    while not parent.exists():
        missing.append(parent)
        parent = parent.parent
    for parent in reversed(missing):
        try:
            parent.mkdir()
        except FileExistsError:
            continue
        give_to_user(parent)
    output.mkdir(exist_ok=False)
    give_to_user(output)
    metadata = {"run_id": run_id, "node_id": args.node_id, "design": args.design, "scope": args.scope,
                "platform": platform.platform(), "kernel": platform.release(), "logical_cpus": os.cpu_count(),
                "host_metrics_scope": "Linux kernel view (WSL VM when running under WSL)",
                "clock_ticks": CLOCK_TICKS, "page_size": PAGE_SIZE, "interval_s": args.interval,
                "network_interval_s": capture_interval, "interfaces": interfaces, "network": args.network,
                "capture_command": command, "nethogs_version": nethogs_version, "source": source_commit(),
                "explicit_processes": args.pid, "gateway_root": str(args.gateway_root.resolve()),
                "hazelcast": "embedded in each worker JVM; not an additional process"}
    write_json(output / "run.json", metadata)
    print(f"Monitoring {args.node_id}: {output}; Ctrl+C stops only the monitor", flush=True)
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda signum, frame: stop.set())
    origin = time.monotonic()
    counts = {"host_samples": 0, "process_samples": 0, "network_frames": 0, "network_rows": 0}
    known, previous_network = {}, {}
    failure = None
    capture = None
    with ExitStack() as stack:
        handles = []

        def table(name, fields):
            handle = stack.enter_context((output / name).open("x", newline=""))
            give_to_user(output / name)
            handles.append(handle)
            writer = csv.DictWriter(handle, fieldnames=BASE + fields)
            writer.writeheader()
            return writer

        host_csv = table("host.csv", ["interval_s", "cpu_percent_all_cores", "memory_total_bytes", "memory_used_bytes", "memory_available_bytes"])
        process_csv = table("processes.csv", ["component", "pid", "start_ticks", "alive", "state", "interval_s", "cpu_percent_one_core", "rss_bytes", "threads"])
        interface_csv = table("interfaces.csv", ["interface", "available", "interval_s", "rx_bytes", "tx_bytes", "rx_bytes_per_s", "tx_bytes_per_s", "rx_drops", "tx_drops"])
        network_csv = table("process-network.csv", ["frame", "complete", "component", "process_name", "pid", "uid", "start_ticks", "attribution", "interval_s", "tx_reported_bytes", "rx_reported_bytes", "tx_reported_bytes_per_s", "rx_reported_bytes_per_s", "counter_reset"])

        def stamp(now=None, epoch=None):
            return {"run_id": run_id, "node_id": args.node_id, "design": args.design, "scope": args.scope,
                    "epoch_s": time.time() if epoch is None else epoch,
                    "elapsed_s": (time.monotonic() if now is None else now) - origin}

        def drain_network():
            if capture is None:
                return
            while True:
                try:
                    frame = capture.frames.get_nowait()
                except queue.Empty:
                    break
                counts["network_frames"] += 1
                for row in frame["rows"]:
                    identity = (row["pid"], row["start_ticks"])
                    key = (identity, row["process_name"])
                    before = previous_network.get(key)
                    interval = frame["monotonic"] - before["monotonic"] if before else 0
                    reset = bool(before and any(row[k] < before[k] for k in ("tx_reported_bytes", "rx_reported_bytes")))
                    attribution = "pid_observed" if row["start_ticks"] is not None else "process_gone"
                    component = known.get(identity, "other")
                    if row["pid"] == 0:
                        attribution, component = "unattributed", "unattributed"
                    rates = {}
                    for direction in ("tx", "rx"):
                        key_bytes = direction + "_reported_bytes"
                        rates[key_bytes + "_per_s"] = rate(row[key_bytes], before[key_bytes] if before and not reset else None, interval)
                    network_csv.writerow({**stamp(frame["monotonic"], frame["epoch_s"]), **row, **rates,
                                          "frame": counts["network_frames"], "complete": int(frame["complete"]),
                                          "component": component, "attribution": attribution,
                                          "interval_s": interval if before else None, "counter_reset": int(reset)})
                    previous_network[key] = {**row, "monotonic": frame["monotonic"]}
                    counts["network_rows"] += 1

        try:
            if command:
                raw = stack.enter_context((output / "nethogs.log").open("x"))
                give_to_user(output / "nethogs.log")
                capture = Capture(command, raw)
            previous_host = host_stat()
            previous_interfaces = network_stat((PROC / "net/dev").read_text())
            previous_processes = selected_processes(processes(), args.gateway_root.resolve(), explicit)
            known.update({(pid, p["start_ticks"]): p["component"] for pid, p in previous_processes.items()})
            last = time.monotonic()
            deadline = origin + args.duration if args.duration else math.inf
            while not stop.is_set() and last < deadline:
                stop.wait(min(args.interval, max(0, deadline - time.monotonic())))
                now = time.monotonic()
                elapsed = now - last
                if capture and (capture.error or capture.process.poll() is not None):
                    raise RuntimeError(capture.error or "NetHogs exited unexpectedly; inspect nethogs.log")
                current_host = host_stat()
                delta = current_host["ticks"] - previous_host["ticks"]
                idle = current_host["idle_ticks"] - previous_host["idle_ticks"]
                busy = 100 * (delta - idle) / delta if delta > 0 and 0 <= idle <= delta else None
                shared = stamp(now)
                host_csv.writerow({**shared, "interval_s": elapsed, "cpu_percent_all_cores": busy,
                                   **{k: v for k, v in current_host.items() if k.startswith("memory_")}})
                counts["host_samples"] += 1
                current_interfaces = network_stat((PROC / "net/dev").read_text())
                for interface in interfaces:
                    current, before = current_interfaces.get(interface), previous_interfaces.get(interface)
                    values = {**shared, "interface": interface, "available": int(current is not None), "interval_s": elapsed}
                    if current:
                        values.update(current)
                        for direction in ("rx", "tx"):
                            key = direction + "_bytes"
                            values[key + "_per_s"] = rate(current[key], before[key] if before else None, elapsed)
                    interface_csv.writerow(values)
                current_processes = selected_processes(processes(), args.gateway_root.resolve(), explicit)
                known.update({(pid, p["start_ticks"]): p["component"] for pid, p in current_processes.items()})
                for pid, info in current_processes.items():
                    process_csv.writerow({**shared, "component": info["component"], "pid": pid,
                                          "start_ticks": info["start_ticks"], "state": info["state"], "alive": 1,
                                          "interval_s": elapsed, "cpu_percent_one_core": cpu_percent(info, previous_processes.get(pid), elapsed),
                                          "rss_bytes": info["rss_bytes"], "threads": info["threads"]})
                    counts["process_samples"] += 1
                for pid, info in previous_processes.items():
                    if pid not in current_processes or current_processes[pid]["start_ticks"] != info["start_ticks"]:
                        process_csv.writerow({**shared, "component": info["component"], "pid": pid,
                                              "start_ticks": info["start_ticks"], "alive": 0, "interval_s": elapsed})
                drain_network()
                for handle in handles:
                    handle.flush()
                previous_host, previous_interfaces, previous_processes, last = current_host, current_interfaces, current_processes, now
        except Exception as error:
            failure = str(error)
        finally:
            if capture:
                capture.close()
                drain_network()
                if capture.error:
                    failure = failure or capture.error
                if counts["network_frames"] == 0:
                    failure = failure or "No NetHogs frames received; inspect nethogs.log"
            write_json(output / "summary.json", {**counts, "completed": failure is None, "error": failure,
                       "elapsed_s": time.monotonic() - origin, "process_network_enabled": command is not None,
                       "components_seen": sorted(set(known.values())), "process_incarnations_seen": len(known)})
    if failure:
        raise RuntimeError(failure)
    print(f"Recorded {counts['host_samples']} node samples and {counts['network_frames']} network frames", flush=True)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError) as error:
        print(f"Monitor failed: {error}", file=sys.stderr)
        sys.exit(1)
