#!/usr/bin/env python3
"""Sample Consul health and the active nginx pool during a chaos run."""

import argparse
from collections import Counter
import json
from pathlib import Path
import re
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import build_opener, ProxyHandler

import queries


HTTP = build_opener(ProxyHandler({}))
GATEWAY_LOGS = ("access.jsonl", "membership.jsonl", "error.log", "template.log")


def services(url, timeout):
    with HTTP.open(url.rstrip("/") + "/v1/health/service/pie-worker", timeout=timeout) as response:
        value = json.load(response)
    if not isinstance(value, list):
        raise ValueError("Consul health response is not a list")
    result = []
    for item in value:
        service = item["Service"]
        result.append({"id": service["ID"], "address": service["Address"],
                       "port": service["Port"], "tags": service.get("Tags", []),
                       "meta": service.get("Meta", {}),
                       "checks": {check["CheckID"]: check["Status"] for check in item["Checks"]}})
    return sorted(result, key=lambda service: service["id"])


def snapshot(consul, runtime, events, timeout):
    instant = time.time_ns()
    row = {"time_ns": instant, "utc": queries.now(), "phase": queries.phase_at(events, instant)}
    try:
        row["services"] = services(consul, timeout)
    except (HTTPError, URLError, TimeoutError, OSError, ValueError, KeyError, TypeError) as error:
        row["consul_error"] = f"{type(error).__name__}: {error}"
    try:
        conf = (runtime / "nginx.conf").read_text()
        row["backends"] = re.findall(r"server (\S+) max_fails=", conf)
    except (OSError, UnicodeDecodeError) as error:
        row["gateway_error"] = f"{type(error).__name__}: {error}"
    return row


def copy_log_segments(runtime, output, offsets):
    for name in GATEWAY_LOGS:
        source = runtime / "logs" / name
        if not source.is_file():
            continue
        with source.open("rb") as stream, (output / ("gateway-" + name)).open("wb") as target:
            stream.seek(offsets.get(name, 0))
            target.write(stream.read(max(0, source.stat().st_size - offsets.get(name, 0))))


def run(args):
    output = args.output.resolve()
    runtime = args.gateway_runtime.resolve()
    if not (output / "run.json").is_file() or not (output / "events.jsonl").is_file():
        raise ValueError("Start queries.py run with this --output before the observer")
    if (output / "summary.json").exists():
        raise ValueError("The query run has already ended")
    if not (runtime / "nginx.conf").is_file():
        raise ValueError("--gateway-runtime must contain the active nginx.conf")
    endpoint = urlsplit(args.consul)
    if endpoint.scheme != "http" or not endpoint.netloc or endpoint.path not in ("", "/"):
        raise ValueError("--consul must be an HTTP agent address")
    offsets = {name: (runtime / "logs" / name).stat().st_size
               for name in GATEWAY_LOGS if (runtime / "logs" / name).is_file()}
    metadata = {"started_utc": queries.now(), "consul": args.consul,
                "gateway_runtime": str(runtime), "interval_s": args.interval,
                "timeout_s": args.timeout, "duration_s": args.duration,
                "gateway_log_initial_offsets": offsets}
    with (output / "observation-run.json").open("x") as stream:
        stream.write(json.dumps(metadata, indent=2) + "\n")
    started = time.monotonic()
    next_sample = started
    counts = Counter()
    previous = None
    try:
        with (output / "observations.jsonl").open("w") as stream:
            while args.duration is None or time.monotonic() - started < args.duration:
                current = time.monotonic()
                if current < next_sample:
                    time.sleep(min(next_sample - current, 0.1))
                    continue
                row = snapshot(args.consul, runtime, output / "events.jsonl", args.timeout)
                state = (json.dumps(row.get("services", []), sort_keys=True),
                         tuple(row.get("backends", [])))
                row["changed"] = previous is not None and state != previous
                previous = state
                stream.write(json.dumps(row) + "\n")
                stream.flush()
                counts["samples"] += 1
                counts["changes"] += bool(row["changed"])
                counts["consul_errors"] += "consul_error" in row
                counts["gateway_errors"] += "gateway_error" in row
                next_sample = max(next_sample + args.interval, time.monotonic())
    except KeyboardInterrupt:
        pass
    finally:
        copy_log_segments(runtime, output, offsets)
        metadata.update(ended_utc=queries.now(), counts=dict(counts))
        (output / "observation-summary.json").write_text(json.dumps(metadata, indent=2) + "\n")
        print(f"Observed {counts['samples']} snapshots; see {output / 'observations.jsonl'}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="Existing query recorder run directory")
    parser.add_argument("--gateway-runtime", type=Path, required=True)
    parser.add_argument("--consul", default="http://127.0.0.1:8500")
    parser.add_argument("--interval", type=float, default=0.5)
    parser.add_argument("--timeout", type=float, default=2.0)
    parser.add_argument("--duration", type=float)
    args = parser.parse_args()
    if args.interval <= 0 or args.timeout <= 0 or (args.duration is not None and args.duration <= 0):
        parser.error("interval, timeout and duration must be positive")
    try:
        run(args)
    except (OSError, ValueError) as error:
        parser.exit(1, f"Chaos observation failed: {error}\n")


if __name__ == "__main__":
    main()
