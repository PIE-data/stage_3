#!/usr/bin/env python3
"""Run Consul Template and nginx until Ctrl+C, with validated configuration reloads."""

import argparse
from datetime import datetime, timezone
import ipaddress
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time
from urllib.parse import urlsplit


def executable(name):
    candidate = shutil.which(name)
    if candidate is None:
        candidate = Path.home() / ".local/share/pie-stage3/bin" / name
    if not os.access(candidate, os.X_OK):
        raise RuntimeError(f"Executable not found: {name}")
    return str(candidate)


def stop(process):
    if process is not None and process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--design", required=True, choices=["A", "B"])
    parser.add_argument("--bind", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--consul", default="http://127.0.0.1:8500")
    parser.add_argument("--run-dir", type=Path)
    args = parser.parse_args()
    ipaddress.IPv4Address(args.bind)
    if not 1024 <= args.port <= 65535:
        parser.error("--port must be between 1024 and 65535")
    endpoint = urlsplit(args.consul)
    if endpoint.scheme != "http" or not endpoint.netloc or endpoint.path not in ("", "/"):
        parser.error("--consul must be an HTTP agent address")

    nginx = executable("nginx")
    template = executable("consul-template")
    source = Path(__file__).resolve().parents[1] / "deploy/gateway/nginx.ctmpl"
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    runtime = (args.run_dir or Path.home() / "s3-gateway" / stamp).resolve()
    runtime.mkdir(parents=True, exist_ok=False)
    (runtime / "logs").mkdir()
    candidate = runtime / "candidate.conf"
    active = runtime / "nginx.conf"
    env = dict(os.environ, S3_DESIGN=args.design, S3_GATEWAY_BIND=args.bind,
               S3_GATEWAY_PORT=str(args.port))
    nginx_args = [nginx, "-p", str(runtime) + "/", "-c", str(active)]
    template_process = None
    nginx_process = None

    def interrupted(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupted)
    print(f"Gateway runtime: {runtime}", flush=True)
    try:
        with (runtime / "logs/template.log").open("w") as template_log, \
                (runtime / "logs/nginx-process.log").open("w") as nginx_log, \
                (runtime / "logs/membership.jsonl").open("w") as membership:
            template_process = subprocess.Popen(
                [template, "-consul-addr=" + args.consul, "-wait=200ms:1s",
                 "-template=" + str(source) + ":" + str(candidate)],
                env=env, stdout=template_log, stderr=subprocess.STDOUT)
            observed = None
            started = time.monotonic()
            while True:
                if template_process.poll() is not None:
                    raise RuntimeError("Consul Template exited; see logs/template.log")
                if nginx_process is not None and nginx_process.poll() is not None:
                    raise RuntimeError("nginx exited; see logs/nginx-process.log and logs/error.log")
                if nginx_process is None and time.monotonic() - started > 60:
                    raise RuntimeError("No valid gateway configuration after 60s; see logs/template.log")
                if candidate.exists():
                    content = candidate.read_bytes()
                    if content != observed:
                        observed = content
                        checked = runtime / "checked.conf"
                        checked.write_bytes(content)
                        validation = subprocess.run(
                            [nginx, "-p", str(runtime) + "/", "-c", str(checked), "-t"],
                            stdout=nginx_log, stderr=subprocess.STDOUT)
                        if validation.returncode:
                            print("Rejected nginx configuration; see logs/nginx-process.log", flush=True)
                        else:
                            checked.replace(active)
                            action = "reload_requested"
                            if nginx_process is None:
                                nginx_process = subprocess.Popen(
                                    nginx_args, stdout=nginx_log, stderr=subprocess.STDOUT)
                                time.sleep(0.3)
                                if nginx_process.poll() is not None:
                                    raise RuntimeError("nginx failed to start; see logs/nginx-process.log")
                                action = "started"
                            else:
                                nginx_process.send_signal(signal.SIGHUP)
                            backends = re.findall(r"server (\S+) max_fails=", content.decode())
                            record = {"time": datetime.now(timezone.utc).isoformat(),
                                      "action": action, "design": args.design, "backends": backends}
                            membership.write(json.dumps(record) + "\n")
                            membership.flush()
                            print(f"{action}: {backends}", flush=True)
                time.sleep(0.2)
    finally:
        stop(template_process)
        stop(nginx_process)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("Gateway stopped.", flush=True)
    except (OSError, ValueError, RuntimeError) as error:
        print(f"Gateway failed: {error}", file=sys.stderr)
        sys.exit(1)
