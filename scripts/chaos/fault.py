#!/usr/bin/env python3
"""Inspect or SIGKILL one worker started by scripts/deploy.py."""

import argparse
import json
import os
from pathlib import Path
import re
import signal
import time

import queries


ROOT = Path(__file__).resolve().parents[2]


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
    pid_file = runtime / "workers/pids" / (worker + ".pid")
    pid = int(pid_file.read_text().strip())
    return read_process(pid, runtime, worker, design, node)


def kill(runtime, worker, design, node, run_dir=None):
    if run_dir is not None:
        if not (run_dir / "run.json").is_file() or not (run_dir / "events.jsonl").is_file():
            raise ValueError("--run-dir must contain an active query recording")
        if (run_dir / "summary.json").exists():
            raise ValueError("The query recording has already ended")
    info = target(runtime, worker, design, node)
    descriptor = os.pidfd_open(info["pid"])
    try:
        # A pidfd targets the verified process even if the numeric PID is later reused.
        read_process(info["pid"], runtime, worker, design, node)
        signal.pidfd_send_signal(descriptor, signal.SIGKILL)
    finally:
        os.close(descriptor)
    event = {"time_ns": time.time_ns(), "utc": queries.now(),
             "phase": "fault", "action": "SIGKILL", **info}
    if run_dir is not None:
        queries.append_json(run_dir / "events.jsonl", event)
    return event


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("inspect", "kill"))
    parser.add_argument("--mode", choices=("local", "two-machine"), required=True)
    parser.add_argument("--design", choices=("A", "B"), required=True)
    parser.add_argument("--node", choices=("local", "andrea", "ivan"), required=True)
    parser.add_argument("--worker", required=True, help="Managed worker name, e.g. worker-2")
    parser.add_argument("--run-dir", type=Path, help="Query recording on the same machine")
    args = parser.parse_args()
    if not re.fullmatch(r"worker-[1-9][0-9]*", args.worker):
        parser.error("--worker must be worker-1, worker-2, etc.")
    if (args.mode == "local") != (args.node == "local"):
        parser.error("Use --node local only with --mode local")
    if args.action == "inspect" and args.run_dir is not None:
        parser.error("--run-dir is only valid for kill")
    runtime = Path.home() / "s3-cluster" / f"{args.mode}-{args.design.lower()}-{('andrea' if args.mode == 'local' else args.node)}"
    try:
        result = target(runtime, args.worker, args.design, args.node) if args.action == "inspect" else \
            kill(runtime, args.worker, args.design, args.node,
                 args.run_dir.resolve() if args.run_dir is not None else None)
        print(json.dumps(result))
    except (OSError, ValueError, ProcessLookupError) as error:
        parser.exit(1, f"Worker fault failed: {error}\n")


if __name__ == "__main__":
    main()
