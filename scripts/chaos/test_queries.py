#!/usr/bin/env python3
"""Exercise the chaos query recorder against a controlled HTTP gateway."""

import importlib.util
import hashlib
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


SCRIPT = Path(__file__).with_name("queries.py")
spec = importlib.util.spec_from_file_location("chaos_queries", SCRIPT)
queries = importlib.util.module_from_spec(spec)
spec.loader.exec_module(queries)


class Gateway(BaseHTTPRequestHandler):
    status = 200
    version = "2"
    limit = 20

    def do_GET(self):
        body = json.dumps({"total": 2, "offset": 0, "limit": self.limit,
                           "results": [{"id": 1}, {"id": 2}]}).encode()
        self.send_response(self.status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Request-ID", "test-request")
        self.send_header("X-Served-By", "node/worker")
        self.send_header("X-Index-Version", self.version)
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        pass


class RecorderTests(unittest.TestCase):
    def test_reference_run_sends_limit_ten_and_records_digest(self):
        with tempfile.TemporaryDirectory() as temporary, ThreadingHTTPServer(("127.0.0.1", 0), Gateway) as server:
            Gateway.status = 200
            Gateway.limit = 10
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            reference = Path(temporary) / "expected.tsv"
            body = json.dumps({"total": 2, "offset": 0, "limit": 10,
                               "results": [{"id": 1}, {"id": 2}]}).encode()
            reference.write_text(f"{hashlib.sha256(body).hexdigest()}\t2\tsea ship\n")
            output = Path(temporary) / "run"
            try:
                result = subprocess.run([sys.executable, str(SCRIPT), "run", "--gateway",
                                         f"http://127.0.0.1:{server.server_port}", "--query", "sea ship",
                                         "--expected", str(reference), "--duration", "0.12", "--interval", "0.03",
                                         "--output", str(output)], capture_output=True, text=True, timeout=5)
                self.assertEqual(0, result.returncode, result.stderr)
                rows = [json.loads(line) for line in (output / "queries.jsonl").read_text().splitlines()]
                self.assertTrue(rows)
                self.assertTrue(all("limit=10" in row["url"] and row["outcome"] == "success" for row in rows))
            finally:
                Gateway.limit = 20
                server.shutdown()
                worker.join()

    def test_reference_hash_detects_wrong_ranking_with_same_total(self):
        expected = b'{"total":2,"offset":0,"limit":10,"results":[{"id":1},{"id":2}]}'
        wrong = b'{"total":2,"offset":0,"limit":10,"results":[{"id":2},{"id":1}]}'
        digest = hashlib.sha256(expected).hexdigest()
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "reference.tsv"
            path.write_text(f"# sha256\ttotal\tquery (captured with limit=10)\n{digest}\t2\tsea ship\n")
            self.assertEqual((digest, 2), queries.reference(path, "sea ship"))
            self.assertEqual("success", queries.classify(expected, {}, 2, None, digest)[0])
            result = queries.classify(wrong, {}, 2, None, digest)
            self.assertEqual("incomplete", result[0])
            self.assertIn("SHA-256", result[1])
            with self.assertRaisesRegex(ValueError, "exactly one"):
                queries.reference(path, "other query")

    def test_classification_requires_declared_reference_for_stale(self):
        body = b'{"total":2,"offset":0,"limit":20,"results":[{},{}]}'
        self.assertEqual("success", queries.classify(body, {"X-Index-Version": "1"}, None, None)[0])
        self.assertEqual("stale", queries.classify(body, {"X-Index-Version": "1"}, None, 2)[0])
        self.assertEqual("incomplete", queries.classify(body, {}, 3, None)[0])
        self.assertEqual("incomplete", queries.classify(b"{", {}, None, None)[0])
        self.assertEqual("incomplete", queries.classify(b'{"total":true,"offset":0,"limit":20,"results":[]}', {}, None, None)[0])
        self.assertEqual("incomplete", queries.classify(b'{"total":1,"offset":0,"limit":20,"results":[]}', {}, None, None)[0])

    def test_record_phases_and_http_failures(self):
        with tempfile.TemporaryDirectory() as temporary, ThreadingHTTPServer(("127.0.0.1", 0), Gateway) as server:
            Gateway.status = 200
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            output = Path(temporary) / "run"
            url = f"http://127.0.0.1:{server.server_port}"
            process = subprocess.Popen([sys.executable, str(SCRIPT), "run", "--gateway", url,
                                        "--query", "sea ship", "--expect-total", "2",
                                        "--min-index-version", "2", "--interval", "0.03",
                                        "--output", str(output)],
                                       stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                self.wait_for_row(output, "baseline", "success")
                self.mark(output, "fault")
                Gateway.status = 503
                self.wait_for_row(output, "fault", "failure")
                self.mark(output, "recovery")
                Gateway.status = 200
                Gateway.version = "1"
                self.wait_for_row(output, "recovery", "stale")
                self.mark(output, "after")
                Gateway.version = "2"
                self.wait_for_row(output, "after", "success")
                process.send_signal(signal.SIGINT)
                stdout, stderr = process.communicate(timeout=10)
                self.assertEqual(0, process.returncode, stderr)
                self.assertIn("Recorded", stdout)
                rows = [json.loads(line) for line in (output / "queries.jsonl").read_text().splitlines()]
                self.assertTrue(any(row["phase"] == "baseline" and row["outcome"] == "success" for row in rows))
                self.assertTrue(any(row["phase"] == "fault" and row["status"] == 503 for row in rows))
                self.assertTrue(any(row["phase"] == "recovery" and row["outcome"] == "stale" for row in rows))
                self.assertTrue(any(row["phase"] == "after" and row["outcome"] == "success" for row in rows))
                self.assertEqual("test-request", rows[0]["request_id"])
                self.assertEqual(len(rows), json.loads((output / "summary.json").read_text())["total_attempts"])
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()
                server.shutdown()
                worker.join()

    def mark(self, output, phase):
        result = subprocess.run([sys.executable, str(SCRIPT), "mark", "--output", str(output),
                                 "--phase", phase], capture_output=True, text=True)
        self.assertEqual(0, result.returncode, result.stderr)

    def wait_for_row(self, output, phase, outcome):
        path = output / "queries.jsonl"
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if path.exists():
                rows = []
                for line in path.read_text().splitlines():
                    try:
                        rows.append(json.loads(line))
                    except json.JSONDecodeError:
                        # The recorder may still be flushing the final line.
                        continue
                if any(row["phase"] == phase and row["outcome"] == outcome for row in rows):
                    return
            time.sleep(0.03)
        self.fail(f"No {outcome} response observed during {phase}")


if __name__ == "__main__":
    unittest.main()
