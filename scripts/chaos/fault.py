#!/usr/bin/env python3
"""Inspect, stop and restart managed workers on local or laboratory nodes."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import subprocess
import sys
import time
from urllib.request import build_opener, ProxyHandler

import queries

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
import deploy  # noqa: E402

HTTP = build_opener(ProxyHandler({}))


def runtime_path(mode, design, node):
    return Path.home() / "s3-cluster" / f"{mode}-{design.lower()}-{('andrea' if mode == 'local' else node)}"


def read_process(pid, runtime, worker, design, node):
    if pid <= 1:
        raise ValueError("Invalid worker PID")
    proc = Path(f"/proc/{pid}")
    args = proc.joinpath("cmdline").read_bytes().split(b"\0")
    expected_jar = str(ROOT / "worker/target/worker.jar").encode()
    if b"-jar" not in args or args[args.index(b"-jar") + 1:args.index(b"-jar") + 2] != [expected_jar]:
        raise ValueError(f"PID {pid} does not run this repository's worker.jar")
    values = {}
    for pair in proc.joinpath("environ").read_bytes().split(b"\0"):
        if b"=" in pair:
            key, value = pair.split(b"=", 1)
            if key in (b"DATA_DIR", b"DESIGN", b"NODE_ID", b"WORKER_ROLES"):
                values[key.decode()] = value.decode()
    expected = {"DATA_DIR": str(runtime / "workers/data" / worker),
                "DESIGN": design, "NODE_ID": node}
    if any(values.get(key) != value for key, value in expected.items()):
        raise ValueError(f"PID {pid} does not belong to {node}/{worker} in this deployment")
    return {"pid": pid, "node": node, "worker": worker, "design": design,
            "roles": values.get("WORKER_ROLES", ""), "data_dir": values["DATA_DIR"]}


def target(runtime, worker, design, node):
    pid = int((runtime / "workers/pids" / (worker + ".pid")).read_text().strip())
    return read_process(pid, runtime, worker, design, node)


def manifest(runtime, mode, design, node):
    record = json.loads((runtime / "deployment.json").read_text())
    if (record.get("mode"), record.get("design"), record.get("node")) != (mode, design, "andrea" if mode == "local" else node):
        raise ValueError("Deployment record does not match the requested node/design")
    count = 3 if mode == "local" else len(deploy.roles(design, node))
    return record, [f"worker-{i}" for i in range(1, count + 1)]


def inspect_node(runtime, mode, design, node):
    _, names = manifest(runtime, mode, design, node)
    infos = []
    for worker in names:
        info = target(runtime, worker, design, node)
        port = 7101 + (int(worker.split("-")[1]) - 1) * 10
        with HTTP.open(f"http://127.0.0.1:{port}/status", timeout=2) as response:
            status = json.load(response)
        if status.get("node_id") != node or status.get("design") != design:
            raise ValueError(f"Unexpected /status identity on {node}/{worker}")
        info["safe"] = status.get("cluster", {}).get("safe") is True
        infos.append(info)
    return infos


def assert_safe(infos, force):
    if not force and any(not item["safe"] for item in infos):
        raise ValueError("A worker reports cluster.safe=false; wait for migration or use --force")


def check_run(run_dir):
    if run_dir is not None:
        if not (run_dir / "run.json").is_file() or not (run_dir / "events.jsonl").is_file():
            raise ValueError("--run-dir must contain an active query recording")
        if (run_dir / "summary.json").exists():
            raise ValueError("The query recording has already ended")


def event(action, phase, infos, run_dir=None, **extra):
    instant = extra.pop("phase_time_ns", time.time_ns())
    row = {"time_ns": instant, "utc": datetime.fromtimestamp(instant / 1e9, timezone.utc).isoformat(), "phase": phase,
           "action": action, "processes": infos, **extra}
    if run_dir is not None:
        queries.append_json(run_dir / "events.jsonl", row)
    return row


def kill_workers(runtime, workers, design, node, force=False, include_consul=False):
    infos = [target(runtime, worker, design, node) for worker in workers]
    if not force:
        for info in inspect_node(runtime, "local" if node == "local" else "cluster", design, node):
            if not info["safe"]:
                raise ValueError("A worker reports cluster.safe=false; wait for migration or use --force")
    consul_record = None
    if include_consul:
        consul_record = json.loads((runtime / "consul.pid.json").read_text())
        if not deploy.owned_process(consul_record):
            raise ValueError("Consul PID does not match the deployment record")
    descriptors = []
    try:
        for info in infos:
            descriptors.append(os.pidfd_open(info["pid"]))
            read_process(info["pid"], runtime, info["worker"], design, node)
        for info, descriptor in zip(infos, descriptors):
            instant = time.time_ns()
            signal.pidfd_send_signal(descriptor, signal.SIGKILL)
            info["fault_time_ns"] = instant
    finally:
        for descriptor in descriptors:
            os.close(descriptor)
    if include_consul:
        fd = os.pidfd_open(consul_record["pid"])
        try:
            if not deploy.owned_process(consul_record):
                raise ValueError("Consul process changed during fault")
            instant = time.time_ns()
            signal.pidfd_send_signal(fd, signal.SIGKILL)
        finally:
            os.close(fd)
        infos.append({"pid": consul_record["pid"], "node": node, "component": "consul", "fault_time_ns": instant})
    return infos


def restart_workers(runtime, workers, design, node, include_consul=False):
    record, allowed = manifest(runtime, "local" if node == "local" else "cluster", design, node)
    if any(worker not in allowed for worker in workers):
        raise ValueError("Worker is not in this deployment")
    for worker in workers:
        path = runtime / "workers/pids" / (worker + ".pid")
        if path.exists():
            try:
                target(runtime, worker, design, node)
            except (OSError, ValueError):
                pass
            else:
                raise ValueError(f"{node}/{worker} is still running")
    if include_consul:
        path = runtime / "consul.pid.json"
        if path.exists() and deploy.owned_process(json.loads(path.read_text())):
            raise ValueError("Consul is still running")
    started_ns = time.time_ns()
    prior_logs = {}
    for worker in workers:
        log = runtime / "workers/logs" / (worker + ".log")
        if log.exists():
            archive = log.with_name(f"{worker}.before-restart-{started_ns}.log")
            shutil.copy2(log, archive)
            prior_logs[worker] = str(archive)
    if include_consul:
        command = deploy.consul_command(record["mode"], record["node"], record["hosts"],
                                        runtime / "consul-data", deploy.gateway.executable("consul"))
        deploy.wait_consul(deploy.start_process(command, path, runtime, "consul"))
    subprocess.run(["bash", str(ROOT / "scripts/run-local.sh"), str(runtime / "worker.env"), *workers], check=True)
    result = []
    for worker in workers:
        deadline = time.monotonic() + 3
        while True:
            try:
                result.append({**target(runtime, worker, design, node), "recovery_start_ns": started_ns,
                               "prior_log": prior_logs.get(worker)})
                break
            except ValueError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.05)
    return result


def kill(runtime, worker, design, node, run_dir=None, force=False):
    check_run(run_dir)
    return event("SIGKILL", "fault", kill_workers(runtime, [worker], design, node, force), run_dir)


def invoke_node(args, node, action, workers=None):
    command = [sys.executable if node == args.local_node or args.mode == "local" else "python3",
               str(ROOT / "scripts/chaos/fault.py") if node == args.local_node or args.mode == "local"
               else str(Path(args.remote_root) / "scripts/chaos/fault.py"),
               action, "--mode", args.mode, "--design", args.design, "--node", node]
    for worker in workers or []:
        command.extend(["--worker", worker])
    if args.force:
        command.append("--force")
    if args.include_consul:
        command.append("--include-consul")
    if args.mode == "cluster" and node != args.local_node:
        address = args.hosts_map[node]
        destination = f"{args.ssh_user + '@' if args.ssh_user else ''}{address}"
        command = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", destination,
                   shlex.join(command)]
    result = subprocess.run(command, capture_output=True, text=True, timeout=90)
    if result.returncode:
        raise RuntimeError(f"{node}: {result.stderr.strip() or result.stdout.strip()}")
    return json.loads(result.stdout)


def coordinate(args):
    nodes = args.node
    if args.mode == "local" and nodes != ["local"]:
        raise ValueError("Local mode requires exactly --node local")
    args.hosts_map = deploy.addresses(args.mode, args.hosts)
    if args.mode == "cluster":
        if any(node not in args.hosts_map for node in nodes):
            raise ValueError("Each --node must be a key in --hosts")
        if not args.remote_root and any(node != args.local_node for node in nodes):
            raise ValueError("--remote-root is required for SSH nodes (same checkout path on each PC)")
    if len(set(nodes)) != len(nodes):
        raise ValueError("Duplicate --node")
    check_run(args.run_dir)
    workers = [args.worker] if args.action in ("inspect", "kill", "restart") else None
    if args.action in ("inspect", "inspect-node"):
        groups = [invoke_node(args, node, "_inspect-node") for node in nodes]
        if args.action == "inspect":
            return [[info for info in group if info["worker"] == args.worker[0]] for group in groups]
        return groups
    # Preflight all hosts, including survivors, before a cluster fault.
    if args.action in ("kill", "kill-node") and not args.force:
        inspected = [invoke_node(args, node, "_inspect-node") for node in args.hosts_map]
        assert_safe([info for group in inspected for info in group], False)
    internal = "_kill" if args.action == "kill" else "_kill-node" if args.action == "kill-node" else "_restart" if args.action == "restart" else "_restart-node"
    start_ns = time.time_ns()
    if internal.startswith("_restart") and args.run_dir is not None:
        event("restart-start", "recovery", [], args.run_dir, nodes=nodes, phase_time_ns=start_ns)
    with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
        futures = {node: pool.submit(invoke_node, args, node, internal, workers) for node in nodes}
        results = {}
        errors = {}
        for node, future in futures.items():
            try:
                results[node] = future.result()
            except Exception as exc:
                errors[node] = str(exc)
    infos = [info for node in nodes for info in results.get(node, [])]
    phase = "fault" if args.action.startswith("kill") else "recovery"
    phase_instant = min((info["fault_time_ns"] for info in infos if "fault_time_ns" in info), default=time.time_ns())
    row = event("SIGKILL" if phase == "fault" else "restart", phase, infos, args.run_dir,
                nodes=nodes, errors=errors, started_ns=start_ns, completed_ns=time.time_ns(),
                phase_time_ns=phase_instant if phase == "fault" else start_ns)
    if errors:
        raise RuntimeError(f"Partial {phase}; event recorded: {json.dumps(row)}")
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("inspect", "inspect-node", "kill", "kill-node", "restart", "restart-node",
                                           "_inspect-node", "_kill", "_kill-node", "_restart", "_restart-node"))
    parser.add_argument("--mode", choices=("local", "cluster"), required=True)
    parser.add_argument("--design", choices=("A", "B"), required=True)
    parser.add_argument("--node", action="append", required=True, help="Repeat for simultaneous lab PC faults")
    parser.add_argument("--worker", action="append", help="Managed worker, e.g. worker-2")
    parser.add_argument("--hosts", type=Path, help="Lab hosts.json, in deployment order")
    parser.add_argument("--local-node", help="Name of this PC in hosts.json (avoids SSH to itself)")
    parser.add_argument("--ssh-user", help="SSH username on remote lab PCs")
    parser.add_argument("--remote-root", help="Absolute repository path on remote PCs")
    parser.add_argument("--force", action="store_true", help="Override the cluster-safe preflight")
    parser.add_argument("--include-consul", action="store_true", help="Also stop/restart the node's Consul agent")
    parser.add_argument("--run-dir", type=Path, help="Active query recording on the coordinator")
    args = parser.parse_args()
    if len(args.node) != 1 and args.action.startswith("_"):
        parser.error("Internal commands require exactly one node")
    if args.action in ("inspect", "kill", "restart", "_kill", "_restart") and (not args.worker or len(args.worker) != 1):
        parser.error("This action requires one --worker")
    if any(not re.fullmatch(r"worker-[1-9][0-9]*", item) for item in args.worker or []):
        parser.error("Invalid worker name")
    if args.action.startswith("_"):
        if args.run_dir is not None:
            parser.error("Internal commands cannot write the coordinator's event log")
        node = args.node[0]
        runtime = runtime_path(args.mode, args.design, node)
        try:
            if args.action == "_inspect-node":
                result = inspect_node(runtime, args.mode, args.design, node)
            elif args.action in ("_kill", "_kill-node"):
                names = args.worker if args.action == "_kill" else manifest(runtime, args.mode, args.design, node)[1]
                result = kill_workers(runtime, names, args.design, node, args.force, args.include_consul)
            else:
                names = args.worker if args.action == "_restart" else manifest(runtime, args.mode, args.design, node)[1]
                result = restart_workers(runtime, names, args.design, node, args.include_consul)
            print(json.dumps(result))
        except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError) as exc:
            parser.exit(1, f"Worker fault failed: {exc}\n")
        return
    if args.action in ("inspect", "inspect-node") and args.run_dir:
        parser.error("Inspection does not write an event log")
    if args.action in ("kill", "restart") and len(args.node) != 1:
        parser.error("Use kill-node/restart-node for more than one node")
    if args.action in ("kill-node", "restart-node", "inspect-node") and args.worker:
        parser.error("--worker is only valid for a single-worker action")
    try:
        print(json.dumps(coordinate(args)))
    except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
        parser.exit(1, f"Worker fault failed: {exc}\n")


if __name__ == "__main__":
    main()
