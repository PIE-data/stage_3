#!/usr/bin/env python3
"""Record a local join/crash/recover trace using an additional Search worker."""

import argparse
from collections import Counter
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import build_opener, ProxyHandler
import uuid

import gateway


HTTP = build_opener(ProxyHandler({}))


def baseline_restored(row, members):
    """Require the original members, passing checks and matching gateway pool."""
    identities = {member["worker_id"] for member in members}
    cluster = row.get("seed_cluster", {})
    if row["status"] != 200 or not cluster.get("safe"):
        return False
    if {member["worker_id"] for member in cluster.get("members", [])} != identities:
        return False
    entries = [item for item in row["services"]
               if item["Service"].get("Meta", {}).get("worker_id") in identities]
    if len(entries) != len(identities):
        return False
    if {item["Service"]["Meta"]["worker_id"] for item in entries} != identities:
        return False
    for item in entries:
        check_ids = {check["CheckID"] for check in item["Checks"]}
        required = {item["Service"]["ID"] + suffix for suffix in ("-live", "-ready")}
        if not required <= check_ids or not all(check["Status"] == "passing" for check in item["Checks"]):
            return False
    expected = {member["http"] for member in members if "search" in member["roles"].split(",")}
    return bool(expected) and set(row["configured_backends"]) == expected


def get(url):
    with HTTP.open(url, timeout=5) as response:
        return json.load(response)


def active_gateway():
    found = []
    home = Path.home()
    candidates = list((home / "s3-gateway").glob("*/nginx.pid"))
    candidates.extend((home / "s3-cluster").glob("local-*-andrea/gateway/*/nginx.pid"))
    for path in candidates:
        try:
            pid = int(path.read_text())
            command = Path(f"/proc/{pid}/cmdline").read_bytes()
            if str(path.parent).encode() in command and b"nginx" in command:
                found.append(path.parent)
        except (OSError, ValueError):
            continue
    if len(found) != 1:
        raise RuntimeError("Specify --gateway-dir with the active gateway runtime directory")
    return found[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--design", choices=("A", "B"), default="B", help="Design of the running local cluster")
    parser.add_argument("--heap", default="512m", help="Maximum Java heap for the additional worker")
    parser.add_argument("--seed", default="http://127.0.0.1:7111")
    parser.add_argument("--consul", default="http://127.0.0.1:8500")
    parser.add_argument("--gateway", default="http://127.0.0.1:8080")
    parser.add_argument("--gateway-dir", type=Path)
    parser.add_argument("--java", default="java")
    parser.add_argument("--output", type=Path, help="Parent directory for run evidence")
    args = parser.parse_args()
    if not re.fullmatch(r"[1-9][0-9]*[mMgG]", args.heap):
        parser.error("--heap must be a positive number with m or g suffix")
    for endpoint in (args.seed, args.consul, args.gateway):
        if urlsplit(endpoint).hostname not in ("127.0.0.1", "localhost"):
            parser.error("This development trace requires local endpoints")
    root = Path(__file__).resolve().parents[1]
    jar = root / "worker/target/worker.jar"
    if not jar.is_file():
        raise RuntimeError("Build worker/target/worker.jar first")
    runtime = (args.gateway_dir or active_gateway()).resolve()
    seed = get(args.seed + "/status")
    if seed["design"] != args.design:
        raise RuntimeError(f"Seed worker runs design {seed['design']}, expected {args.design}")
    if len(seed["cluster"]["members"]) < 2:
        raise RuntimeError("Start at least two baseline workers before this trace")
    peers = []
    for member in seed["cluster"]["members"]:
        match = re.fullmatch(r"\[([^]]+)\]:(\d+)", member["address"])
        if not match or match[1] not in ("127.0.0.1", "localhost"):
            raise RuntimeError("Baseline must be a local Hazelcast cluster")
        peers.append(match[1] + ":" + match[2])
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    endpoint = f"127.0.0.1:{port}"
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ") + f"-{args.design}-local"
    output = (args.output or root / "results/discovery") / run_id
    output.mkdir(parents=True)
    metadata = {"run_id": run_id, "scope": "single-machine development",
                "design": args.design, "heap": args.heap,
                "fault": "SIGKILL of the extra worker only",
                "seed": seed, "gateway_runtime": str(runtime), "extra_endpoint": endpoint,
                "query": "sea", "request_model": "one synchronous query per sample",
                "sampling_sleep_s": 0.25}
    (output / "run.json").write_text(json.dumps(metadata, indent=2) + "\n")
    print(f"Evidence: {output}", flush=True)
    process = None
    completed = False
    worker_log = None
    origin = time.monotonic()
    stage = "baseline"
    times = {}
    response_counts = Counter()
    gateway_files = ("logs/access.jsonl", "logs/membership.jsonl", "logs/error.log", "logs/template.log")
    offsets = {name: (runtime / name).stat().st_size for name in gateway_files}

    with (output / "samples.jsonl").open("w") as samples, (output / "events.jsonl").open("w") as events:
        def event(name, **details):
            row = {"event": name, "elapsed_s": time.monotonic() - origin,
                   "utc": datetime.now(timezone.utc).isoformat(), **details}
            times[name] = row["elapsed_s"]
            events.write(json.dumps(row) + "\n")
            events.flush()
            print(name, details, flush=True)
            return row["elapsed_s"]

        def sample():
            started = time.monotonic()
            row = {"phase": stage, "elapsed_s": started - origin,
                   "utc": datetime.now(timezone.utc).isoformat()}
            try:
                try:
                    response = HTTP.open(args.gateway + "/api/search?q=sea", timeout=5)
                except HTTPError as error:
                    response = error
                with response:
                    body = response.read().decode()
                    row.update(status=response.status, request_id=response.headers.get("X-Request-ID"),
                               served_by=response.headers.get("X-Served-By"),
                               index_version=response.headers.get("X-Index-Version"), body=body)
            except (URLError, TimeoutError, OSError) as error:
                row.update(status=0, error=str(error))
            response_counts[str(row["status"])] += 1
            row["latency_ms"] = (time.monotonic() - started) * 1000
            try:
                row["services"] = get(args.consul + "/v1/health/service/pie-worker")
            except (URLError, TimeoutError, OSError) as error:
                row["services"] = []
                row["consul_error"] = str(error)
            try:
                row["seed_cluster"] = get(args.seed + "/status")["cluster"]
            except (URLError, TimeoutError, OSError) as error:
                row["seed_cluster"] = {}
                row["seed_error"] = str(error)
            config = (runtime / "nginx.conf").read_text()
            row["configured_backends"] = re.findall(r"server (\S+) max_fails=", config)
            samples.write(json.dumps(row) + "\n")
            samples.flush()
            return row

        def wait_for(name, condition, timeout=120):
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                row = sample()
                if condition(row):
                    event(name, request_id=row.get("request_id"), served_by=row.get("served_by"))
                    return row
                time.sleep(0.25)
            raise RuntimeError("Timed out waiting for " + name)

        def own_services(row):
            return [item for item in row["services"]
                    if item["Service"]["Address"] == "127.0.0.1" and item["Service"]["Port"] == port]

        def ready(row):
            entries = own_services(row)
            return len(entries) == 1 and all(check["Status"] == "passing" for check in entries[0]["Checks"])

        def healthy_cluster(row):
            return row["status"] == 200 and row["seed_cluster"].get("safe", False)

        def launch(label):
            identity = str(uuid.uuid4())
            env = dict(os.environ, WORKER_ROLES="search", NODE_ID=seed["node_id"], WORKER_ID=identity,
                       DESIGN=args.design, SERVER_PORT=str(port), SERVER_BIND="127.0.0.1", ADVERTISE_HOST="127.0.0.1",
                       HZ_INTERFACE="127.0.0.1", HZ_CLUSTER_NAME=seed["cluster"]["name"],
                       HZ_MEMBERS=",".join(peers), HZ_PORT=peers[0].rsplit(":", 1)[1], HZ_PORT_COUNT="20",
                       CONSUL_AGENT_URL=args.consul, DATA_DIR=str(output / "data"))
            env.pop("CONFIG_FILE", None)
            log = (output / (label + ".log")).open("w")
            try:
                worker = subprocess.Popen([args.java, "-Xmx" + args.heap, "-jar", str(jar)],
                                          cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT)
            except Exception:
                log.close()
                raise
            event(label + "_started", pid=worker.pid, worker_id=identity)
            return worker, log, seed["node_id"] + "/" + identity

        try:
            wait_for("baseline_healthy", lambda row: baseline_restored(row, seed["cluster"]["members"]))
            for _ in range(8):
                sample()
                time.sleep(0.25)
            stage = "join"
            process, worker_log, identity = launch("joining_worker")
            wait_for("join_registered", lambda row: len(own_services(row)) == 1)
            wait_for("join_passing", ready)
            wait_for("join_configured", lambda row: endpoint in row["configured_backends"])
            wait_for("join_served", lambda row: row["status"] == 200 and row.get("served_by") == identity)
            wait_for("cluster_safe_before_fault", healthy_cluster)
            stage = "crash"
            event("kill_sent", pid=process.pid, worker=identity)
            process.kill()
            process.wait()
            worker_log.close()
            worker_log = None
            wait_for("crashed_worker_not_passing", lambda row: bool(own_services(row)) and not ready(row))
            wait_for("crashed_worker_removed_from_configuration",
                     lambda row: endpoint not in row["configured_backends"])
            wait_for("survivor_served", lambda row: row["status"] == 200 and row.get("served_by") != identity)
            for _ in range(12):
                row = sample()
                if row.get("served_by") == identity and row["status"] == 200:
                    raise RuntimeError("Stopped worker still reported as serving a successful response")
                time.sleep(0.25)
            wait_for("surviving_cluster_safe", healthy_cluster)
            stage = "recover"
            process, worker_log, recovered = launch("recovered_worker")
            wait_for("recovered_registration_replaced", lambda row: len(own_services(row)) == 1
                     and own_services(row)[0]["Service"]["Meta"]["worker_id"] == recovered.rsplit("/", 1)[1])
            wait_for("recovered_passing", ready)
            wait_for("recovered_configured", lambda row: endpoint in row["configured_backends"])
            wait_for("recovered_served", lambda row: row["status"] == 200 and row.get("served_by") == recovered)
            event("recovery_verified")
            measurements = {
                "join_to_passing_s": times["join_passing"] - times["joining_worker_started"],
                "join_to_configured_s": times["join_configured"] - times["joining_worker_started"],
                "join_to_served_s": times["join_served"] - times["joining_worker_started"],
                "kill_to_not_passing_s": times["crashed_worker_not_passing"] - times["kill_sent"],
                "kill_to_removed_configuration_s": times["crashed_worker_removed_from_configuration"] - times["kill_sent"],
                "restart_to_served_s": times["recovered_served"] - times["recovered_worker_started"],
                "sampled_query_status_counts_before_cleanup": dict(response_counts),
                "scope": "single-machine development with the existing index state",
            }
            completed = True
        except Exception as error:
            event("trace_failed", error=str(error))
            raise
        finally:
            stage = "cleanup"
            gateway.stop(process)
            if worker_log is not None:
                worker_log.close()
            if completed:
                try:
                    wait_for("cleanup_complete", lambda row: not own_services(row)
                             and baseline_restored(row, seed["cluster"]["members"]), timeout=60)
                except RuntimeError as error:
                    completed = False
                    event("cleanup_failed", error=str(error))
                measurements.update(sampled_query_status_counts=dict(response_counts),
                                    cleanup_verified=completed)
                (output / "summary.json").write_text(json.dumps(measurements, indent=2) + "\n")
            for name in gateway_files:
                with (runtime / name).open("rb") as source:
                    source.seek(offsets[name])
                    (output / Path(name).name).write_bytes(source.read())
            event("extra_worker_stopped")
        if not completed:
            raise RuntimeError("Trace cleanup incomplete; inspect the saved evidence")
        event("trace_passed")
    print("PASS: local join/crash/recover trace recorded; see events.jsonl and samples.jsonl", flush=True)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("Trace interrupted; the extra worker was stopped.", file=sys.stderr)
        sys.exit(130)
    except (OSError, ValueError, RuntimeError) as error:
        print(f"Trace failed: {error}", file=sys.stderr)
        sys.exit(1)
