#!/usr/bin/env python3
"""Check health and gateway observations with a controlled Consul response."""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest


SCRIPT = Path(__file__).with_name("observe.py")


class Consul(BaseHTTPRequestHandler):
    status = "passing"

    def do_GET(self):
        value = [{"Service": {"ID": "worker-1", "Address": "127.0.0.1", "Port": 7111,
                              "Tags": ["search"], "Meta": {"node_id": "ivan"}},
                  "Checks": [{"CheckID": "worker-1-live", "Status": "passing"},
                             {"CheckID": "worker-1-ready", "Status": self.status}]}]
        body = json.dumps(value).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        pass


class ObservationTests(unittest.TestCase):
    def test_records_health_and_nginx_changes(self):
        with tempfile.TemporaryDirectory() as temporary, ThreadingHTTPServer(("127.0.0.1", 0), Consul) as server:
            Consul.status = "passing"
            server_thread = threading.Thread(target=server.serve_forever, daemon=True)
            server_thread.start()
            root = Path(temporary)
            output = root / "run"
            output.mkdir()
            (output / "run.json").write_text("{}\n")
            events = output / "events.jsonl"
            events.touch()
            runtime = root / "gateway"
            (runtime / "logs").mkdir(parents=True)
            conf = runtime / "nginx.conf"
            conf.write_text("server 127.0.0.1:7111 max_fails=1;\n")
            log = runtime / "logs/membership.jsonl"
            log.write_text("baseline log\n")
            process = subprocess.Popen([sys.executable, str(SCRIPT), "--output", str(output),
                                        "--gateway-runtime", str(runtime), "--interval", "0.03",
                                        "--consul", f"http://127.0.0.1:{server.server_port}"],
                                       stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                self.wait_for(output, lambda row: row.get("backends") == ["127.0.0.1:7111"]
                              and row.get("services", [{}])[0].get("checks", {}).get("worker-1-ready") == "passing")
                with events.open("a") as stream:
                    stream.write(json.dumps({"time_ns": time.time_ns(), "phase": "fault"}) + "\n")
                Consul.status = "critical"
                conf.write_text("server 127.0.0.1:7121 max_fails=1;\n")
                with log.open("a") as stream:
                    stream.write("fault log\n")
                self.wait_for(output, lambda row: row["phase"] == "fault" and row.get("changed")
                              and row.get("backends") == ["127.0.0.1:7121"]
                              and row.get("services", [{}])[0].get("checks", {}).get("worker-1-ready") == "critical")
                process.send_signal(signal.SIGINT)
                _, stderr = process.communicate(timeout=10)
                self.assertEqual(0, process.returncode, stderr)
                copied = (output / "gateway-membership.jsonl").read_text()
                self.assertEqual("fault log\n", copied)
                summary = json.loads((output / "observation-summary.json").read_text())
                self.assertGreaterEqual(summary["counts"]["changes"], 1)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()
                server.shutdown()
                server_thread.join()

    def wait_for(self, output, condition):
        deadline = time.monotonic() + 15
        path = output / "observations.jsonl"
        while time.monotonic() < deadline:
            if path.exists():
                for line in path.read_text().splitlines():
                    try:
                        if condition(json.loads(line)):
                            return
                    except (json.JSONDecodeError, KeyError):
                        continue
            time.sleep(0.03)
        self.fail("Expected observation was not recorded")


if __name__ == "__main__":
    unittest.main()
